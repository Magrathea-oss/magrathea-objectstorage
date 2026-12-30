package com.example.magrathea.bootstrap;

import java.io.IOException;
import java.lang.annotation.Annotation;
import java.util.LinkedHashSet;
import java.util.Set;
import org.springframework.aot.hint.BindingReflectionHintsRegistrar;
import org.springframework.aot.hint.MemberCategory;
import org.springframework.aot.hint.RuntimeHints;
import org.springframework.aot.hint.RuntimeHintsRegistrar;
import org.springframework.aot.hint.TypeReference;
import org.springframework.core.io.Resource;
import org.springframework.core.io.support.PathMatchingResourcePatternResolver;
import org.springframework.util.ClassUtils;

/**
 * GraalVM Native Image runtime hints for all 31 Magrathea Object Storage modules (KA-5).
 *
 * <p>Registers embedded YAML storage catalogs ({@code storage-policies/*.yaml},
 * {@code storage-devices/*.yaml}, {@code disk-sets/*.yaml}), Spring YAML profiles,
 * static Web Console / offline User Manual assets (excluding bulky test reports),
 * Bouncy Castle classical + NIST FIPS 203/204/205 Post-Quantum JCA providers, and
 * Jackson 3 / Jackson 2 XML/JSON/YAML serialization DTOs across all modules so the
 * standalone native executable boots cleanly without a JVM on both {@code linux/amd64}
 * and {@code linux/arm64} (Raspberry Pi).</p>
 */
public final class MagratheaNativeRuntimeHints implements RuntimeHintsRegistrar {

    private static final MemberCategory[] SERIALIZATION_MEMBERS = {
        MemberCategory.INVOKE_PUBLIC_CONSTRUCTORS,
        MemberCategory.INVOKE_DECLARED_CONSTRUCTORS,
        MemberCategory.INVOKE_PUBLIC_METHODS,
        MemberCategory.INVOKE_DECLARED_METHODS,
        MemberCategory.ACCESS_PUBLIC_FIELDS,
        MemberCategory.ACCESS_DECLARED_FIELDS
    };

    private static final String[] DTO_SCAN_PATTERNS = {
        "classpath*:com/example/magrathea/**/*.class"
    };

    @Override
    public void registerHints(RuntimeHints hints, ClassLoader classLoader) {
        hints.resources()
            .registerPattern("application*.yml")
            .registerPattern("application*.yaml")
            .registerPattern("application*.properties")
            .registerPattern("storage-policies/*.yaml")
            .registerPattern("storage-policies/*.yml")
            .registerPattern("storage-devices/*.yaml")
            .registerPattern("storage-devices/*.yml")
            .registerPattern("disk-sets/*.yaml")
            .registerPattern("disk-sets/*.yml")
            .registerPattern("static/index.html")
            .registerPattern("static/favicon.svg")
            .registerPattern("static/icons.svg")
            .registerPattern("static/product-manifest.json")
            .registerPattern("static/_redirects")
            .registerPattern("static/assets/**")
            .registerPattern("static/docs/*.json")
            .registerPattern("static/docs/arc42/**")
            .registerPattern("static/docs/c4/**")
            .registerPattern("static/docs/usermanual/**")
            .registerPattern("META-INF/spring/**")
            .registerPattern("META-INF/build-info.properties");

        registerBouncyCastleHints(hints);
        registerProjectSerializationHints(hints, classLoader);
    }

    private static void registerBouncyCastleHints(RuntimeHints hints) {
        String[] reflectionTypes = {
            "org.bouncycastle.jce.provider.BouncyCastleProvider",
            "org.bouncycastle.pqc.jcajce.provider.BouncyCastlePQCProvider",
            "org.bouncycastle.jcajce.provider.symmetric.AES$ECB",
            "org.bouncycastle.jcajce.provider.symmetric.AES$GCM",
            "org.bouncycastle.jcajce.provider.symmetric.AES$KeyGen",
            "org.bouncycastle.jcajce.provider.asymmetric.edec.KeyPairGeneratorSpi$Ed25519",
            "org.bouncycastle.jcajce.provider.asymmetric.edec.KeyPairGeneratorSpi$X25519",
            "org.bouncycastle.jcajce.provider.asymmetric.edec.SignatureSpi$Ed25519",
            "org.bouncycastle.jcajce.provider.asymmetric.edec.KeyAgreementSpi$X25519",
            "org.bouncycastle.pqc.jcajce.provider.mlkem.MLKEMKeyPairGeneratorSpi",
            "org.bouncycastle.pqc.jcajce.provider.mlkem.MLKEMKeyFactorySpi",
            "org.bouncycastle.pqc.jcajce.provider.mlkem.MLKEMKeyGeneratorSpi",
            "org.bouncycastle.pqc.jcajce.provider.mldsa.MLDSAKeyPairGeneratorSpi",
            "org.bouncycastle.pqc.jcajce.provider.mldsa.MLDSAKeyFactorySpi",
            "org.bouncycastle.pqc.jcajce.provider.mldsa.SignatureSpi$MLDSA",
            "org.bouncycastle.pqc.jcajce.provider.slhdsa.SLHDSAKeyPairGeneratorSpi",
            "org.bouncycastle.pqc.jcajce.provider.slhdsa.SLHDSAKeyFactorySpi",
            "org.bouncycastle.pqc.jcajce.provider.slhdsa.SignatureSpi$Direct"
        };
        for (String typeName : reflectionTypes) {
            hints.reflection().registerType(
                TypeReference.of(typeName),
                MemberCategory.INVOKE_PUBLIC_CONSTRUCTORS,
                MemberCategory.INVOKE_DECLARED_CONSTRUCTORS,
                MemberCategory.INVOKE_PUBLIC_METHODS,
                MemberCategory.ACCESS_PUBLIC_FIELDS);
        }
    }

    private static void registerProjectSerializationHints(RuntimeHints hints, ClassLoader classLoader) {
        ClassLoader effectiveLoader = classLoader != null ? classLoader : MagratheaNativeRuntimeHints.class.getClassLoader();
        PathMatchingResourcePatternResolver resolver = new PathMatchingResourcePatternResolver(effectiveLoader);
        BindingReflectionHintsRegistrar bindingRegistrar = new BindingReflectionHintsRegistrar();
        Set<Class<?>> registered = new LinkedHashSet<>();

        for (String pattern : DTO_SCAN_PATTERNS) {
            Resource[] resources;
            try {
                resources = resolver.getResources(pattern);
            } catch (IOException ignored) {
                continue;
            }
            for (Resource resource : resources) {
                String className = toClassName(resource);
                if (className == null || className.endsWith("Test") || className.contains("__BeanDefinitions")) {
                    continue;
                }
                Class<?> candidate;
                try {
                    candidate = ClassUtils.forName(className, effectiveLoader);
                } catch (Throwable ignored) {
                    continue;
                }
                if (isSerializationCandidate(candidate) && registered.add(candidate)) {
                    hints.reflection().registerType(candidate, SERIALIZATION_MEMBERS);
                    try {
                        bindingRegistrar.registerReflectionHints(hints.reflection(), candidate);
                    } catch (Throwable ignored) {
                        // Direct reflection registration already applied.
                    }
                }
            }
        }
    }

    private static String toClassName(Resource resource) {
        try {
            String path = resource.getURL().toString();
            int idx = path.indexOf("/com/example/magrathea/");
            if (idx < 0 || !path.endsWith(".class")) {
                return null;
            }
            String relative = path.substring(idx + 1, path.length() - ".class".length());
            return relative.replace('/', '.');
        } catch (IOException ignored) {
            return null;
        }
    }

    private static boolean isSerializationCandidate(Class<?> candidate) {
        if (candidate.isInterface() || candidate.isAnnotation() || candidate.isSynthetic()) {
            return false;
        }
        String name = candidate.getName();
        if (name.contains("$$")
            || name.contains("SpringCGLIB")
            || name.startsWith("com.example.magrathea.cluster.")
            || name.startsWith("com.example.magrathea.storageengine.cluster.infrastructure.control.ratis.")) {
            return false;
        }
        if (name.contains(".yaml.dto.") || name.contains(".s3api.dto.")) {
            return true;
        }
        if (candidate.isRecord() || candidate.isEnum()) {
            return true;
        }
        for (Annotation annotation : candidate.getDeclaredAnnotations()) {
            String annName = annotation.annotationType().getName();
            if (annName.startsWith("com.fasterxml.jackson.") || annName.startsWith("tools.jackson.")) {
                return true;
            }
        }
        return false;
    }
}
