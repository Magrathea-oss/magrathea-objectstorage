import com.sun.source.tree.*;
import com.sun.source.util.*;

import javax.tools.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.*;

/** Parse-only Java 21 syntax evidence. Never claims type resolution or runtime reachability. */
public final class ExecutionScopes extends TreePathScanner<Void, Void> {
    private final CompilationUnitTree unit;
    private final SourcePositions positions;
    private final List<Map<String, Object>> scopes;
    private final Deque<Map<String, Object>> stack = new ArrayDeque<>();
    private String enclosingType;
    private final String path;

    private ExecutionScopes(CompilationUnitTree unit, SourcePositions positions, Path root,
                            List<Map<String, Object>> scopes) {
        this.unit = unit;
        this.positions = positions;
        this.scopes = scopes;
        path = root.relativize(Path.of(unit.getSourceFile().toUri())).toString().replace('\\', '/');
        enclosingType = unit.getPackageName() == null ? "" : unit.getPackageName().toString();
    }

    private long start(Tree tree) { return positions.getStartPosition(unit, tree); }

    private String context() {
        // Only invocation arguments, never a nearby lexical line or an assumed scheduler.
        TreePath child = getCurrentPath();
        for (TreePath p = child.getParentPath(); p != null; child = p, p = p.getParentPath()) {
            if (p.getLeaf() instanceof MethodInvocationTree call
                    && call.getArguments().contains(child.getLeaf())) {
                return callName(call.getMethodSelect());
            }
        }
        return "none-observed";
    }

    private Map<String, Object> enter(Tree tree, String kind, String name, int arity,
                                     String signature, List<String> annotations) {
        long begin = start(tree);
        long end = positions.getEndPosition(unit, tree);
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("id", path + "@" + begin + ":" + kind);
        row.put("path", path);
        row.put("kind", kind);
        row.put("type", enclosingType);
        row.put("name", name);
        row.put("arity", arity);
        row.put("signature", signature);
        row.put("start_utf16", begin);
        row.put("end_utf16", end);
        row.put("line", unit.getLineMap().getLineNumber(begin));
        row.put("end_line", unit.getLineMap().getLineNumber(Math.max(begin, end - 1)));
        row.put("parent", stack.isEmpty() ? null : stack.peek().get("id"));
        row.put("argument_operator", context());
        row.put("annotations", annotations);
        row.put("outbound", new ArrayList<Map<String, Object>>());
        scopes.add(row);
        stack.push(row);
        return row;
    }

    @SuppressWarnings("unchecked")
    private void event(Tree tree, String kind, String name, int arity, String receiver) {
        if (stack.isEmpty()) return;
        Map<String, Object> call = new LinkedHashMap<>();
        call.put("kind", kind);
        call.put("name", name);
        call.put("arity", arity);
        call.put("receiver", receiver.length() <= 160 ? receiver : receiver.substring(0, 160) + "…");
        call.put("start_utf16", start(tree));
        call.put("end_utf16", positions.getEndPosition(unit, tree));
        call.put("line", unit.getLineMap().getLineNumber(start(tree)));
        ((List<Map<String, Object>>) stack.peek().get("outbound")).add(call);
    }

    private static List<String> annotations(ModifiersTree modifiers) {
        return modifiers.getAnnotations().stream().map(Object::toString).toList();
    }

    @Override public Void visitClass(ClassTree tree, Void unused) {
        String previous = enclosingType;
        String name = tree.getSimpleName().toString();
        if (name.isEmpty()) name = "<anonymous@" + start(tree) + ">";
        enclosingType += (enclosingType.isEmpty() ? "" : ".") + name;
        Map<String, Object> row = enter(tree, "type", name, -1, tree.getKind() + " " + name,
                annotations(tree.getModifiers()));
        row.put("extends", tree.getExtendsClause() == null ? "" : tree.getExtendsClause().toString());
        row.put("implements", tree.getImplementsClause().stream().map(Object::toString).toList());
        super.visitClass(tree, unused);
        stack.pop();
        enclosingType = previous;
        return null;
    }

    @Override public Void visitMethod(MethodTree tree, Void unused) {
        boolean constructor = tree.getReturnType() == null;
        String name = constructor ? enclosingType.substring(enclosingType.lastIndexOf('.') + 1)
                                  : tree.getName().toString();
        String signature = (constructor ? "" : tree.getReturnType() + " ") + name + "("
                + String.join(", ", tree.getParameters().stream().map(Object::toString).toList()) + ")";
        enter(tree, constructor ? "constructor" : "method", name, tree.getParameters().size(),
                signature, annotations(tree.getModifiers()));
        if (tree.getModifiers().getFlags().contains(javax.lang.model.element.Modifier.SYNCHRONIZED)) {
            event(tree, "monitor", "synchronized-method", 0, "");
        }
        super.visitMethod(tree, unused);
        stack.pop();
        return null;
    }

    @Override public Void visitVariable(VariableTree tree, Void unused) {
        if (getCurrentPath().getParentPath().getLeaf() instanceof ClassTree) {
            enter(tree, "field", tree.getName().toString(), -1, tree.getType() + " " + tree.getName(),
                    annotations(tree.getModifiers()));
            super.visitVariable(tree, unused);
            stack.pop();
            return null;
        }
        return super.visitVariable(tree, unused);
    }

    @Override public Void visitBlock(BlockTree tree, Void unused) {
        if (getCurrentPath().getParentPath().getLeaf() instanceof ClassTree) {
            enter(tree, "initializer", tree.isStatic() ? "<clinit>" : "<init-block>", -1,
                    tree.isStatic() ? "static initializer" : "instance initializer", List.of());
            super.visitBlock(tree, unused);
            stack.pop();
            return null;
        }
        return super.visitBlock(tree, unused);
    }

    @Override public Void visitLambdaExpression(LambdaExpressionTree tree, Void unused) {
        enter(tree, "lambda", "<lambda>", tree.getParameters().size(),
                "lambda(" + String.join(", ", tree.getParameters().stream().map(Object::toString).toList()) + ")",
                List.of());
        super.visitLambdaExpression(tree, unused);
        stack.pop();
        return null;
    }

    private static String callName(ExpressionTree select) {
        return select instanceof MemberSelectTree member ? member.getIdentifier().toString() : select.toString();
    }

    @Override public Void visitMethodInvocation(MethodInvocationTree tree, Void unused) {
        String receiver = tree.getMethodSelect() instanceof MemberSelectTree member
                ? member.getExpression().toString() : "<unqualified>";
        event(tree, "call", callName(tree.getMethodSelect()), tree.getArguments().size(), receiver);
        return super.visitMethodInvocation(tree, unused);
    }

    @Override public Void visitMemberReference(MemberReferenceTree tree, Void unused) {
        event(tree, "reference", tree.getName().toString(), -1, tree.getQualifierExpression().toString());
        return super.visitMemberReference(tree, unused);
    }

    @Override public Void visitNewClass(NewClassTree tree, Void unused) {
        String type = tree.getIdentifier().toString().replaceAll("<.*>", "");
        event(tree, "new", type.substring(type.lastIndexOf('.') + 1), tree.getArguments().size(), type);
        return super.visitNewClass(tree, unused);
    }

    @Override public Void visitNewArray(NewArrayTree tree, Void unused) {
        event(tree, "allocation", "array", tree.getDimensions().size(), String.valueOf(tree.getType()));
        return super.visitNewArray(tree, unused);
    }

    @Override public Void visitSynchronized(SynchronizedTree tree, Void unused) {
        event(tree, "monitor", "synchronized-block", 0, tree.getExpression().toString());
        return super.visitSynchronized(tree, unused);
    }

    @Override public Void visitTry(TryTree tree, Void unused) {
        if (!tree.getResources().isEmpty()) {
            event(tree, "implicit-close", "try-resources", tree.getResources().size(), "");
        }
        return super.visitTry(tree, unused);
    }

    @Override public Void scan(Tree tree, Void unused) {
        if (tree != null && switch (tree.getKind()) {
            case FOR_LOOP, ENHANCED_FOR_LOOP, WHILE_LOOP, DO_WHILE_LOOP -> true;
            default -> false;
        }) event(tree, "iteration", tree.getKind().toString(), 0, "");
        return super.scan(tree, unused);
    }

    private static String json(Object value) {
        if (value == null) return "null";
        if (value instanceof Number || value instanceof Boolean) return value.toString();
        if (value instanceof Map<?, ?> map) {
            return "{" + String.join(",", map.entrySet().stream()
                    .map(e -> json(e.getKey().toString()) + ":" + json(e.getValue())).toList()) + "}";
        }
        if (value instanceof List<?> list) return "[" + String.join(",", list.stream().map(ExecutionScopes::json).toList()) + "]";
        StringBuilder out = new StringBuilder("\"");
        for (char c : value.toString().toCharArray()) {
            if (c == '\\' || c == '"') out.append('\\').append(c);
            else if (c < 32) out.append(String.format(Locale.ROOT, "\\u%04x", (int) c));
            else out.append(c);
        }
        return out.append('"').toString();
    }

    public static void main(String[] args) throws Exception {
        if (args.length != 2) throw new IllegalArgumentException("root and relative source-list required");
        if (Runtime.version().feature() != 21) throw new IllegalStateException("Java 21 is required");
        Path root = Path.of(args[0]).toAbsolutePath().normalize();
        List<Path> sources = Files.readAllLines(Path.of(args[1]), StandardCharsets.UTF_8).stream()
                .map(root::resolve).sorted().toList();
        JavaCompiler compiler = ToolProvider.getSystemJavaCompiler();
        DiagnosticCollector<JavaFileObject> diagnostics = new DiagnosticCollector<>();
        List<Map<String, Object>> scopes = new ArrayList<>();
        try (StandardJavaFileManager manager = compiler.getStandardFileManager(diagnostics, Locale.ROOT, StandardCharsets.UTF_8)) {
            JavacTask task = (JavacTask) compiler.getTask(null, manager, diagnostics,
                    List.of("--release", "21", "-proc:none"), null, manager.getJavaFileObjectsFromPaths(sources));
            SourcePositions positions = Trees.instance(task).getSourcePositions();
            for (CompilationUnitTree unit : task.parse()) new ExecutionScopes(unit, positions, root, scopes).scan(unit, null);
        }
        List<Diagnostic<? extends JavaFileObject>> errors = diagnostics.getDiagnostics().stream()
                .filter(d -> d.getKind() == Diagnostic.Kind.ERROR).toList();
        if (!errors.isEmpty()) throw new IllegalStateException("Java syntax errors: " + errors);
        System.out.println(json(scopes));
    }
}
