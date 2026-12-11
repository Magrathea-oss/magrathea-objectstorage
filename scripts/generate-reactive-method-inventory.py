#!/usr/bin/env python3
"""RX-00 derivative syntax evidence, not a call graph or execution certification.

No third-party Python packages, Maven build or project class loading. Java 21 public
compiler APIs parse production source, including dormant profiles and callbacks.
Machine-readable detail goes to target; only the compact summary is tracked.
"""
import argparse
from collections import Counter, defaultdict
import hashlib
import json
from pathlib import Path
import re
import subprocess
import sys
import tempfile
import xml.etree.ElementTree as ET

ROOT = Path(__file__).resolve().parents[1]
CONTRACTS = Path("docs/roadmaps/reactive-execution-contracts.json")
LEDGER = Path("docs/roadmaps/reactive-execution-inventory.md")
INITIAL = Path("docs/roadmaps/reactive-execution-initial-candidates.txt")
SUMMARY = Path("docs/roadmaps/reactive-execution-method-inventory.md")
REVIEWS = Path("docs/roadmaps/reactive-execution-reviewed-boundaries.json")
APPROVALS = Path("docs/roadmaps/reactive-execution-design-approval.json")
MAVEN_MODEL_INPUTS = ("pom.xml", "*/pom.xml", ".mvn/magrathea-platform.xml")
OPEN_DECISION_STATES = {"approval-required", "review-required"}
TERMINALS = ("assembly", "subscription", "onNext", "success", "empty", "error", "cancellation", "retry", "lifecycle")
DIMENSIONS = ("active", "pending", "retained_bytes", "input_bytes", "frame_bytes",
              "page_records", "deadline_ms", "retry_attempts", "retry_age_ms",
              "shutdown_drain_ms", "cleanup_active", "cleanup_pending", "cleanup_retained_bytes")
POSITIVE = set(DIMENSIONS) - {"pending", "retry_age_ms", "cleanup_pending"}
OBLIGATIONS = ["library workers/defaults", "reflection and Spring wiring", "inherited/generated dispatch",
               "profile selection", "runtime thread placement", "success/empty/error/cancel/retry ownership",
               "partial startup and actual shutdown termination"]


def digest(data):
    return hashlib.sha256(data).hexdigest()


def canonical(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":")) + "\n"


def integer_product(expression, name):
    """Small, fail-closed decimal/product subset, not a Java constant evaluator."""
    token = r"(?:0|[1-9][0-9]*(?:_[0-9]+)*)(?:[lL])?"
    if not isinstance(expression, str) or not re.fullmatch(rf"{token}(?:\s*\*\s*{token})*", expression):
        raise ValueError(f"{name}: unsupported integer expression")
    value, wide = 1, False
    for part in expression.split("*"):
        part = part.strip()
        is_long = part[-1:] in {"l", "L"}
        literal = int(part.rstrip("lL").replace("_", ""))
        if literal > (2**63 - 1 if is_long else 2**31 - 1):
            raise ValueError(f"{name}: unsupported overflowing integer expression")
        wide |= is_long
        value *= literal
        if value > (2**63 - 1 if wide else 2**31 - 1):
            raise ValueError(f"{name}: unsupported overflowing integer expression")
    return value


def numeric_provenance(root, contract):
    evidence = {}
    paths = set(source_paths(root))
    for observation_id, observation in contract["observed"].items():
        source = observation["source"]
        if source not in paths:
            raise ValueError(f"{observation_id}: numeric evidence must name production Java source")
        text = (root / source).read_text(encoding="utf-8")
        for literal in observation["evidence_literals"]:
            if literal not in text:
                raise ValueError(f"{observation_id}: stale default source evidence: {literal}")
        numeric = {field for field, value in observation.items() if isinstance(value, (int, float))}
        bindings = observation.get("numeric_bindings", {})
        for field in sorted(numeric):
            name = f"{observation_id}.{field}"
            binding = bindings.get(field)
            if not isinstance(binding, dict):
                raise ValueError(f"{name}: missing numeric binding")
            expression = binding.get("expression")
            value = integer_product(expression, name)
            literal = binding.get("literal")
            if (not isinstance(literal, str) or not literal or text.count(literal) != 1
                    or not re.search(r"(?<![\w.])" + re.escape(expression) + r"(?![\w.])", literal)):
                raise ValueError(f"{name}: ambiguous or stale numeric source literal")
            conversion = binding.get("conversion")
            if conversion == "identity" and re.search(
                    r"Duration\.\w+\(\s*" + re.escape(expression) + r"\s*\)", literal):
                raise ValueError(f"{name}: unsupported duration binding")
            if conversion != "identity":
                durations = {"seconds-to-ms": ("Seconds", 1000), "minutes-to-ms": ("Minutes", 60000)}
                if conversion not in durations:
                    raise ValueError(f"{name}: unsupported duration binding")
                method, multiplier = durations[conversion]
                if not re.search(r"Duration\.of" + method + r"\(\s*" + re.escape(expression) + r"\s*\)", literal):
                    raise ValueError(f"{name}: unsupported duration binding")
                value *= multiplier
            unit = binding.get("unit")
            if unit not in {"workers", "tasks", "milliseconds", "records", "repairs", "files", "bytes", "frames", "retries", "requests", "connections", "audit-events", "seconds", "utf16-code-units"}:
                raise ValueError(f"{name}: unsupported observed unit")
            if conversion != "identity" and unit != "milliseconds":
                raise ValueError(f"{name}: incompatible duration unit")
            if type(observation[field]) is not int or observation[field] != value:
                raise ValueError(f"{name}: observed value mismatch")
            evidence[name] = {"source": source, "source_sha256": digest((root / source).read_bytes()),
                              "literal": literal, "expression": expression, "conversion": conversion, "unit": unit, "value": value}
        if set(bindings) != numeric:
            raise ValueError(f"{observation_id}: numeric binding without observed number")
    calculations = contract.get("calculations")
    if not isinstance(calculations, dict) or not calculations:
        raise ValueError("missing configured input allowance calculations")
    for name, calculation in calculations.items():
        if calculation.get("kind") != "configured-input-allowance" or calculation.get("runtime_bound") is not False:
            raise ValueError(f"{name}: not a runtime bound")
        if calculation.get("unit") != "bytes" or not calculation.get("context") or not calculation.get("exclusions"):
            raise ValueError(f"{name}: missing calculation scope or exclusions")
        if not calculation.get("blocking_decisions") or any(d not in contract["decisions"] for d in calculation["blocking_decisions"]):
            raise ValueError(f"{name}: missing or unknown blocking decision")
        factors = calculation.get("factors")
        if not isinstance(factors, list) or len(factors) != 2 or any(f not in evidence for f in factors):
            raise ValueError(f"{name}: unknown observed factor")
        if [evidence[f]["unit"] for f in factors] != ["requests", "bytes"]:
            raise ValueError(f"{name}: incompatible factor units")
        value = evidence[factors[0]]["value"] * evidence[factors[1]]["value"]
        if type(calculation.get("value")) is not int or calculation["value"] != value:
            raise ValueError(f"{name}: calculation mismatch")
    return evidence


def load_design_approval(root, contract, approval_path=None):
    """Check recorded design consent, not the identity/authenticity of its human author."""
    if contract.get("design_approval") != APPROVALS.as_posix():
        raise ValueError("missing checked design approval")
    approval = json.loads((approval_path or root / APPROVALS).read_text(encoding="utf-8"))
    if approval.get("schema_version") != 1 or approval.get("scope") != "design-only":
        raise ValueError("unsupported design approval scope")
    for field in ("id", "authority", "request_context", "user_response"):
        if not isinstance(approval.get(field), str) or not approval[field].strip():
            raise ValueError(f"design approval: missing {field}")
    if not isinstance(approval.get("limitations"), list) or not approval["limitations"]:
        raise ValueError("design approval: missing limitations")
    if approval.get("reviewed_production_revision") != contract.get("reviewed_production_revision"):
        raise ValueError("design approval: different production baseline")
    if approval.get("runtime_validated") is not False:
        raise ValueError("design approval cannot validate runtime")
    if approval.get("native_residuals_approved") != []:
        raise ValueError("design approval cannot approve native call sites")
    if approval.get("rx01_authorized") is not False:
        raise ValueError("design approval does not authorize RX-01")
    adrs = contract.get("design_adrs")
    guards = approval.get("adr_sha256")
    if not isinstance(adrs, list) or not adrs or not isinstance(guards, dict) or set(guards) != set(adrs):
        raise ValueError("missing approved ADR identity")
    for adr, expected in guards.items():
        if not re.fullmatch(r"docs/adr/\d{4}-[\w-]+\.md", adr) or digest((root / adr).read_bytes()) != expected:
            raise ValueError(f"stale approved ADR: {adr}")
        if "- Status: Accepted" not in (root / adr).read_text(encoding="utf-8"):
            raise ValueError(f"approved ADR is not accepted: {adr}")
    for section, hash_field, state, label in (
            ("decisions", "decision_sha256", "accepted-design", "decision"),
            ("proposals", "envelope_sha256", "accepted-design-not-runtime-validated", "envelope")):
        expected_hashes = approval.get(hash_field)
        if not isinstance(expected_hashes, dict) or not expected_hashes:
            raise ValueError(f"design approval: missing {hash_field}")
        accepted = set()
        for name, item in contract[section].items():
            if item["status"] != state:
                if item.get("approval_ref") is not None:
                    raise ValueError(f"{name}: unaccepted {label} has approval reference")
                continue
            accepted.add(name)
            if item.get("approval_ref") != approval["id"]:
                raise ValueError(f"{name}: missing design approval reference")
            if name not in expected_hashes:
                raise ValueError(f"{name}: {label} was not approved")
            if digest(canonical(item).encode()) != expected_hashes[name]:
                raise ValueError(f"{name}: stale approved {label}")
            if section == "decisions":
                adr_id = item.get("proposal", "").removeprefix("ADR-")
                if not re.fullmatch(r"\d{4}", adr_id) or not any(p.startswith(f"docs/adr/{adr_id}-") for p in guards):
                    raise ValueError(f"{name}: missing approved ADR identity")
        if accepted != set(expected_hashes):
            raise ValueError(f"design approval: changed accepted {section} set")
    return approval


def load_contracts(path, root, approval_path=None):
    contract = json.loads(path.read_text(encoding="utf-8"))
    if contract.get("schema_version") != 1:
        raise ValueError("unsupported contract schema_version")
    if not contract.get("decisions") or not contract.get("proposals"):
        raise ValueError("decisions and proposals must not be empty")
    for name, envelope in contract["proposals"].items():
        for field in DIMENSIONS:
            if field not in envelope:
                raise ValueError(f"{name}: missing budget dimension {field}")
            value = envelope[field]
            if type(value) is not int or value < (1 if field in POSITIVE else 0):
                raise ValueError(f"{name}: invalid budget dimension {field}: {value}")
        for field in ("owner", "admission", "rejection", "cancellation", "terminal_cleanup", "rationale"):
            if not isinstance(envelope.get(field), str) or not envelope[field].strip():
                raise ValueError(f"{name}: missing {field}")
        if envelope.get("status") not in {"proposed-not-approved", "accepted-design-not-runtime-validated"}:
            raise ValueError(f"{name}: design envelope cannot claim runtime acceptance")
        if not envelope.get("blocking_decisions"):
            raise ValueError(f"{name}: missing blocking_decisions")
        for decision in envelope["blocking_decisions"]:
            if decision not in contract["decisions"]:
                raise ValueError(f"{name}: unknown decision {decision}")
    for name, decision in contract["decisions"].items():
        if decision.get("status") not in OPEN_DECISION_STATES | {"accepted-design"}:
            raise ValueError(f"{name}: unsupported decision state")
    for number in range(13):
        wave = f"RX-{number:02}"
        if wave not in contract["wave_reviews"]:
            raise ValueError(f"missing wave review {wave}")
        review = contract["wave_reviews"][wave]
        if not review.get("decision_refs"):
            raise ValueError(f"{wave}: missing blocking budget decision")
        for decision in review["decision_refs"]:
            if decision not in contract["decisions"]:
                raise ValueError(f"{wave}: unknown decision {decision}")
        for budget in review["budget_refs"]:
            if budget not in contract["proposals"] and budget not in contract["observed"]:
                raise ValueError(f"{wave}: unknown budget {budget}")
    approval = load_design_approval(root, contract, approval_path)
    return contract, numeric_provenance(root, contract), approval


def ledger_entries(root):
    entries = {}
    module = base = None
    for line in (root / LEDGER).read_text(encoding="utf-8").splitlines():
        if line.startswith("## "):
            module, base = line[3:], None
        match = re.fullmatch(r"Base: `([^`]+)`", line)
        if match:
            base = match[1]
        match = re.fullmatch(r"\| `([^`]+\.java)` \| ([^|]+) \| (.+) \|", line)
        if match:
            if not base or not module:
                raise ValueError(f"ledger source has no module/base: {line}")
            path = f"{module}/{base}{match[1]}"
            if path in entries:
                raise ValueError(f"duplicate ledger source: {path}")
            waves = re.findall(r"RX-\d\d", match[2])
            if not waves:
                raise ValueError(f"unassigned ledger source: {path}")
            entries[path] = {"waves": waves, "disposition_to_establish": match[3]}
    if not entries:
        raise ValueError("empty ledger")
    return entries


def source_paths(root):
    ns = {"m": "http://maven.apache.org/POM/4.0.0"}
    modules = {node.text for node in ET.parse(root / "pom.xml").findall("m:modules/m:module", ns)}
    paths = sorted(p.relative_to(root).as_posix() for p in root.glob("*/src/main/java/**/*.java"))
    if not paths:
        raise ValueError("no production Java sources")
    outside = {p.split('/')[0] for p in paths} - modules
    if outside:
        raise ValueError(f"production modules outside the root reactor: {sorted(outside)}")
    return paths


def categories(call):
    name, receiver, kind = call["name"], call["receiver"], call["kind"]
    result = []
    if kind in {"monitor", "implicit-close", "allocation", "iteration"}:
        result.append(kind)
    if re.search(r"\b(Files|FileChannel|AsynchronousFileChannel|InputStream|OutputStream|RandomAccessFile)\b", receiver) or name in {
            "force", "readAllBytes", "readAllLines", "getUsableSpace", "newDirectoryStream"}:
        result.append("io-candidate")
    if name in {"sleep", "wait", "notify", "notifyAll", "await", "awaitTermination", "block", "blockLast", "blockFirst"}:
        result.append("wait-candidate")
    if name == "join":
        result.append("computation-candidate" if receiver in {"String", "java.lang.String"} else "join-review")
    if "Scheduler" in receiver or "Executor" in receiver or name in {
            "subscribeOn", "publishOn", "subscribe", "schedule", "submit", "execute", "startVirtualThread"}:
        result.append("scheduling-candidate")
    if name in {"collectList", "collectMap", "collectMultimap", "toList", "toArray", "buffer", "cache", "replay", "toByteArray"}:
        result.append("retention-candidate")
    if name in {"digest", "doFinal", "encode", "decode", "compress", "decompress", "sign", "verify", "randomUUID"}:
        result.append("computation-candidate")
    if name in {"retry", "retryWhen", "repeat", "timeout", "delay", "delayElement", "interval", "now", "instant", "nanoTime"}:
        result.append("time-retry-candidate")
    if name in {"doFinally", "doOnCancel", "doOnError", "onErrorResume", "using", "usingWhen", "thenReturn", "close", "dispose", "shutdown"}:
        result.append("terminal-eager-review")
    return sorted(set(result))


def extract_scopes(root, paths):
    with tempfile.TemporaryDirectory(prefix="rx00-ast-") as temporary:
        listing = Path(temporary) / "sources.txt"
        listing.write_text("\n".join(paths) + "\n", encoding="utf-8")
        process = subprocess.run(["java", "--source", "21", str(ROOT / "scripts/reactive-inventory/ExecutionScopes.java"),
                                  str(root), str(listing)], capture_output=True, text=True, encoding="utf-8", timeout=180)
        if process.returncode:
            raise ValueError(f"AST extraction failed ({process.returncode}): {process.stderr}")
        scopes = json.loads(process.stdout)
    if len({scope["id"] for scope in scopes}) != len(scopes):
        raise ValueError("duplicate AST scope identity")
    for scope in scopes:
        for call in scope["outbound"]:
            call["categories"] = categories(call)
    return scopes


def load_reviews(root, path, scopes, contract):
    catalog = json.loads(path.read_text(encoding="utf-8"))
    if catalog.get("schema_version") != 1 or not isinstance(catalog.get("reviews"), dict) or not catalog["reviews"]:
        raise ValueError("invalid or empty manual review catalog")
    by_id = {scope["id"]: scope for scope in scopes}
    known_paths = set(source_paths(root)) | {
        path.relative_to(root).as_posix()
        for pattern in MAVEN_MODEL_INPUTS for path in root.glob(pattern) if path.is_file()
    }
    known_budgets = set(contract["observed"]) | set(contract["proposals"]) | set(contract["decisions"])
    for name, review in catalog["reviews"].items():
        if review.get("status") != "source-reviewed-runtime-pending" or review.get("runtime_validated") is not False or review.get("native_residual_approved") is not False:
            raise ValueError(f"{name}: manual source review cannot approve runtime or native residuals")
        for field in ("profile", "trigger", "provider", "disposition"):
            if not isinstance(review.get(field), str) or not review[field].strip():
                raise ValueError(f"{name}: missing {field}")
        for field in ("callers", "scope_ids", "budget_refs"):
            if not isinstance(review.get(field), list) or not review[field] or any(not isinstance(v, str) or not v.strip() for v in review[field]):
                raise ValueError(f"{name}: missing {field}")
        for terminal in TERMINALS:
            value = review.get("terminals", {}).get(terminal)
            if not isinstance(value, str) or not value.strip():
                raise ValueError(f"{name}: missing terminal {terminal}")
        guards = review.get("source_guards")
        if not isinstance(guards, dict) or not guards:
            raise ValueError(f"{name}: missing source_guards")
        for source, expected in guards.items():
            if source not in known_paths or digest((root / source).read_bytes()) != expected:
                raise ValueError(f"{name}: stale source identity: {source}")
        for scope_id in review["scope_ids"]:
            if scope_id not in by_id:
                raise ValueError(f"{name}: unknown scope: {scope_id}")
            if by_id[scope_id]["path"] not in guards:
                raise ValueError(f"{name}: unguarded scope: {scope_id}")
        for budget in review["budget_refs"]:
            if budget not in known_budgets:
                raise ValueError(f"{name}: unknown budget reference: {budget}")
    return catalog


def generate(root, contract_path, review_path=None, approval_path=None):
    contract, provenance, approval = load_contracts(contract_path, root, approval_path)
    open_decisions = {name for name, decision in contract["decisions"].items()
                      if decision["status"] in OPEN_DECISION_STATES}
    ledger = ledger_entries(root)
    initial_lines = (root / INITIAL).read_text(encoding="utf-8").splitlines()
    initial = set(initial_lines)
    if len(initial) != 125 or len(initial_lines) != 125:
        raise ValueError("initial candidate manifest must contain exactly 125 unique paths")
    paths = source_paths(root)
    missing = (set(ledger) | initial) - set(paths)
    if missing or initial - set(ledger):
        raise ValueError(f"missing source or unassigned initial candidates: {sorted(missing | (initial - set(ledger)))}")
    scopes = extract_scopes(root, paths)
    review_catalog = load_reviews(root, review_path or root / REVIEWS, scopes, contract)
    reviewed_by = defaultdict(list)
    for review_id, review in review_catalog["reviews"].items():
        for scope_id in review["scope_ids"]:
            reviewed_by[scope_id].append(review_id)
    by_file, callers = defaultdict(list), defaultdict(list)
    all_categories = Counter()
    for scope in scopes:
        by_file[scope["path"]].append(scope["id"])
        scope["manual_review_refs"] = sorted(reviewed_by[scope["id"]])
        scope["review_status"] = ("syntax-only; source-review attached, runtime evidence required"
                                  if scope["manual_review_refs"] else "syntax-only; manual context review required")
        scope["inbound_key"] = scope["name"] if scope["kind"] in {"method", "constructor"} else None
        for index, call in enumerate(scope["outbound"]):
            call["categories"] = categories(call)
            all_categories.update(call["categories"])
            if call["kind"] in {"call", "new", "reference"}:
                callers[call["name"]].append({"scope": scope["id"], "outbound_index": index})
    files = []
    for path in paths:
        entry = ledger.get(path, {"waves": ["RX-00", "RX-12"],
                                  "disposition_to_establish": "review called helpers, implicit behavior and bounds; no purity inference"})
        budgets, decisions = set(), {"RXD-002"}
        for wave in entry["waves"]:
            if wave not in contract["wave_reviews"]:
                raise ValueError(f"unknown wave {wave}: {path}")
            review = contract["wave_reviews"][wave]
            budgets.update(review["budget_refs"])
            decisions.update(review["decision_refs"])
        files.append({"path": path, "sha256": digest((root / path).read_bytes()),
                      "module": path.split('/')[0], "initial_candidate": path in initial,
                      "ledger_anchor": path in ledger, **entry, "scopes": by_file[path],
                      "review_owner": path.split('/')[0] + " maintainers",
                      "budget_review_refs": sorted(budgets), "decision_review_refs": sorted(decisions),
                      "blocking_decision_refs": sorted(decisions & open_decisions),
                      "profile": "unresolved; inspect ancestor annotations plus wiring/resources",
                      "terminal_paths": "unresolved; success/empty/error/cancel/retry/start-failure/stop all required"})
    # Include configuration, protocol and dependency inputs missed by a Java keyword inventory.
    ancillary = sorted({p.relative_to(root).as_posix() for pattern in (
        *MAVEN_MODEL_INPUTS, "*/src/main/resources/**/*", "*/src/main/proto/**/*")
        for p in root.glob(pattern) if p.is_file() and "/static/" not in p.as_posix()})
    manifest = {row["path"]: row["sha256"] for row in files}
    ancillary_manifest = {p: digest((root / p).read_bytes()) for p in ancillary}
    targeted_files = {scope["path"] for scope in scopes if scope["manual_review_refs"]}
    missing_ledger_reviews = sorted(path for path in ledger if path not in targeted_files)
    reviewed_count = sum(bool(scope["manual_review_refs"]) for scope in scopes)
    summary = {"production_files": len(files), "production_modules": len({f['module'] for f in files}),
               "initial_candidates": len(initial), "ledger_anchors": len(ledger), "scopes": len(scopes),
               "numeric_bindings": len(provenance), "capacity_calculations": len(contract["calculations"]),
               "manual_review_groups": len(review_catalog["reviews"]),
               "manually_reviewed_scopes": reviewed_count,
               "files_with_targeted_reviews": len(targeted_files),
               "ledger_files_without_targeted_review": len(missing_ledger_reviews),
               "reviews_sha256": digest(canonical(review_catalog).encode()),
               "approval_sha256": digest(canonical(approval).encode()),
               "scope_kinds": dict(Counter(s["kind"] for s in scopes)),
               "outbound_events": sum(len(s["outbound"]) for s in scopes),
               "candidate_categories": dict(sorted(all_categories.items())),
               "unassigned_initial_candidates": 0,
               "additional_files_owned_by_rx00_rx12": len(files) - len(ledger),
               "source_sha256": digest(canonical(manifest).encode()),
               "ancillary_sha256": digest(canonical(ancillary_manifest).encode()),
               "contract_sha256": digest(canonical(contract).encode()),
               "ledger_sha256": digest((root / LEDGER).read_bytes()),
               "initial_manifest_sha256": digest((root / INITIAL).read_bytes()),
               "extractor_sha256": digest((ROOT / "scripts/reactive-inventory/ExecutionScopes.java").read_bytes()),
               "generator_sha256": digest(Path(__file__).read_bytes())}
    return {"schema_version": 1, "summary": summary, "files": files, "scopes": scopes,
            "caller_index": dict(sorted(callers.items())), "ancillary_manifest": ancillary_manifest,
            "caller_semantics": "syntactic name candidates only; arity is evidence, not overload/type/dispatch resolution",
            "obligations": OBLIGATIONS, "contracts": contract,
            "manual_reviews": review_catalog["reviews"], "numeric_provenance": provenance,
            "design_approval": approval,
            "gate": {"ready_for_next_wave": False, "runtime_validated": False,
                     "accepted_design_decisions": sorted(approval["decision_sha256"]),
                     "accepted_design_envelopes": sorted(approval["envelope_sha256"]),
                     "open_decisions": sorted(open_decisions),
                     "unassigned_initial_candidates": 0,
                     "scopes_without_manual_review": len(scopes) - reviewed_count,
                     "ledger_files_without_targeted_review": missing_ledger_reviews,
                     "unresolved_context_scopes": len(scopes),
                     "reason": "Design approval resolves only its exact policy, scope and envelope; technical review and runtime evidence remain required."}}


def markdown(inventory):
    s = inventory["summary"]
    lines = ["# Reactive-execution method inventory — syntax baseline", "",
             "Generated by `scripts/generate-reactive-method-inventory.py`; do not edit this derivative summary.",
             "Contract: `specs/reactive-execution-inventory.feature` (REQ-RX-001..010).",
             "See [reviewed caller/terminal boundaries and decisions](reactive-execution-budgets.md).", "",
             "**RX-00 remains partial.** Every source has review ownership; this is not a resolved call graph,",
             "a measured budget, a defect count, native-residual acceptance or readiness for RX-01.", "",
             "## Reproducible coverage", "", "| Quantity | Count |", "|---|---:|"]
    for key in ("production_files", "production_modules", "initial_candidates", "ledger_anchors", "scopes",
                "outbound_events", "unassigned_initial_candidates", "additional_files_owned_by_rx00_rx12",
                "manual_review_groups", "manually_reviewed_scopes", "files_with_targeted_reviews",
                "ledger_files_without_targeted_review", "numeric_bindings", "capacity_calculations"):
        lines.append(f"| {key} | {s[key]} |")
    lines += ["", "All other files are assigned RX-00/RX-12 **review**, not waived as pure/unreachable.",
              "Methods, constructors, fields, initializer blocks, nested types and lambdas have distinct IDs.",
              "Member references retain the referencing scope; inherited/implicit generated bodies stay unresolved.", "",
              "| AST scope | Count |", "|---|---:|"]
    for key, value in sorted(s["scope_kinds"].items()):
        lines.append(f"| {key} | {value} |")
    lines += ["", "## Source identity", "", "Digests exclude checkout paths, timestamps, HEAD and generated UI/static resources.",
              "Ancillary identity covers reactor POMs, production resources and protobuf inputs, not library internals.", ""]
    for key in ("source_sha256", "ancillary_sha256", "contract_sha256", "reviews_sha256", "approval_sha256", "ledger_sha256", "initial_manifest_sha256", "extractor_sha256", "generator_sha256"):
        lines.append(f"- {key}: `{s[key]}`")
    lines += ["", "## Module ownership", "", "| Module | Files | Ledger anchors | Scopes |", "|---|---:|---:|---:|"]
    for module in sorted({f["module"] for f in inventory["files"]}):
        files = [f for f in inventory["files"] if f["module"] == module]
        lines.append(f"| `{module}` | {len(files)} | {sum(f['ledger_anchor'] for f in files)} | {sum(len(f['scopes']) for f in files)} |")
    lines += ["", "## Source-bound manual reviews", "",
              "These manually traced groups supplement syntax candidates, not runtime dispatch or residual approval.",
              "All caller/profile/terminal observations are in `reactive-execution-reviewed-boundaries.json`.",
              "Every target scope and supporting source is SHA-bound; stale or incomplete reviews fail generation.", "",
              "| Review | Exact scopes | Budget/decision references |", "|---|---:|---|"]
    for review_id, review in sorted(inventory["manual_reviews"].items()):
        lines.append(f"| `{review_id}` | {len(review['scope_ids'])} | {', '.join(review['budget_refs'])} |")
    lines += ["", "## Source-derived configuration arithmetic", "",
              "Numeric defaults bind explicit expressions in unique source literals and declared unit conversions.",
              "This is source-text provenance, not Java constant/type resolution or runtime enforcement.",
              "Products are configured input allowances, NOT measured heap, retained-byte ceilings or approved budgets.", "",
              "| Calculation | Source factors | Bytes of input allowance |", "|---|---|---:|"]
    for name, calculation in sorted(inventory["contracts"]["calculations"].items()):
        lines.append(f"| `{name}` | {' × '.join(calculation['factors'])} | {calculation['value']} |")
    gate = inventory["gate"]
    lines += ["", "## Design approval and remaining closure gate", "",
              "RXA-001 records explicit user approval of ADRs 0105/0106 and the exact PROP-EXPIRY design envelope.",
              "Its content guards detect stale reuse, not the authenticity of whoever edits the approval record.",
              "Legacy catalog keys `proposals` and `blocking_decisions` do not override each entry's explicit status.",
              "No native call site, runtime behavior or start of RX-01 is approved by this record.", "",
              "- Design decisions accepted: " + ", ".join(gate["accepted_design_decisions"]),
              "- Technical decisions still open: " + ", ".join(gate["open_decisions"]),
              f"- Syntax scopes without attached manual review: {gate['scopes_without_manual_review']}",
              f"- Runtime contexts pending: {gate['unresolved_context_scopes']}",
              "- `ready_for_next_wave=false`; assigning a file owner is not reviewing its scopes.", "",
              "The JSON lists every ledger file with no targeted scope review. Supporting-source guards are not",
              "counted as target reviews; the absence of a target is not proof that nobody inspected that file.",
              "Review counts include fields/types as well as executable scopes, not a count of runtime defects.", "",
              "## Machine-readable detail and limitations", "",
              "`execution-inventory.json` contains every file SHA-256, exact UTF-16 source span/signature,",
              "enclosing type, parent scope, argument operator, outbound event and indexed inbound name candidate.",
              "`inbound_key` addresses `caller_index`; each candidate points to a scope plus outbound index.",
              "Receiver text is a 160-character preview; the source span retains the full expression.",
              "No outbound call is discarded because it has no heuristic category. An empty category is not purity.",
              "File `budget_review_refs` are review inputs, not claims that all methods use those providers.",
              "Profile and all terminal-path review obligations remain explicit. No scope is auto-closed.", "",
              "Use the Dockerfile export procedure in the budget catalog; large JSON detail stays in `target/`,",
              "not in generated bootstrap static resources. `--check` checks this summary against current inputs.",
              "Freshness success never changes the readiness verdict or Gherkin support tags.", ""]
    return "\n".join(lines)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=ROOT)
    parser.add_argument("--contracts", type=Path)
    parser.add_argument("--reviews", type=Path, help="override source-bound manual review catalog for contract validation")
    parser.add_argument("--approvals", type=Path, help="override recorded design approval for contract validation")
    parser.add_argument("--output-dir", type=Path, default=ROOT / "target/reactive-inventory")
    parser.add_argument("--check", action="store_true", help="check the tracked summary, without writing it")
    parser.add_argument("--validate-contracts", action="store_true")
    parser.add_argument("--syntax-only", action="store_true", help="parse a disposable fixture reactor without a review ledger")
    args = parser.parse_args()
    root = args.root.resolve()
    contract_path = args.contracts or root / CONTRACTS
    try:
        if args.validate_contracts:
            load_contracts(contract_path, root, args.approvals)
            print("OK: numeric provenance and checked design approval (not runtime bounds or RX-01 authorization)")
            return 0
        if args.syntax_only:
            paths = source_paths(root)
            inventory = {"scopes": extract_scopes(root, paths),
                         "files": {p: digest((root / p).read_bytes()) for p in paths},
                         "runtime_validated": False}
            args.output_dir.mkdir(parents=True, exist_ok=True)
            (args.output_dir / "execution-inventory.json").write_text(canonical(inventory), encoding="utf-8")
            print("OK: disposable syntax evidence only")
            return 0
        inventory = generate(root, contract_path, args.reviews, args.approvals)
        rendered = markdown(inventory)
        if args.check:
            if not (root / SUMMARY).exists() or (root / SUMMARY).read_text(encoding="utf-8") != rendered:
                raise ValueError(f"STALE: {SUMMARY}")
        else:
            args.output_dir.mkdir(parents=True, exist_ok=True)
            (args.output_dir / "execution-inventory.json").write_text(canonical(inventory), encoding="utf-8")
            (args.output_dir / SUMMARY.name).write_text(rendered, encoding="utf-8")
        print("OK: syntax inventory; RX-00 PARTIAL; next-wave readiness=false")
        return 0
    except (ValueError, OSError, KeyError, ET.ParseError, subprocess.TimeoutExpired) as error:
        print(f"ERROR: {error}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
