package com.example.magrathea.s3api.adapter.web;

import com.example.magrathea.s3api.security.S3AwsQueryIdentityStore;
import com.example.magrathea.s3api.security.S3AwsQueryIdentityStore.AccessKeyEntry;
import com.example.magrathea.s3api.security.S3AwsQueryIdentityStore.IamGroup;
import com.example.magrathea.s3api.security.S3AwsQueryIdentityStore.IamRole;
import com.example.magrathea.s3api.security.S3AwsQueryIdentityStore.IamUser;
import com.example.magrathea.s3api.security.S3AwsQueryIdentityStore.OidcProvider;
import com.example.magrathea.s3api.security.S3AwsQueryIdentityStore.SnsTopic;
import com.example.magrathea.s3api.security.S3AwsQueryIdentityStore.StsSessionMeta;
import com.example.magrathea.s3api.security.S3IamPolicyEngine;
import com.example.magrathea.s3api.security.S3SecurityAuthorizer;
import com.example.magrathea.s3api.security.S3SigV4Verifier;
import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.core.io.buffer.DataBufferUtils;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.web.reactive.function.server.ServerRequest;
import org.springframework.web.reactive.function.server.ServerResponse;
import reactor.core.publisher.Mono;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

import java.net.URLDecoder;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

/**
 * AWS Query-protocol HTTP adapter for sibling IAM, STS, and SNS APIs on {@code POST /} (Wave F).
 *
 * <p>Handles signed SigV4 {@code /iam/aws4_request}, {@code /sts/aws4_request}, and
 * {@code /sns/aws4_request} requests, plus unsigned {@code AssumeRoleWithWebIdentity}
 * requests targeting IAM roles created in {@link S3AwsQueryIdentityStore}.</p>
 */
public final class S3AwsQueryProtocolHandler {

    public static final String WEB_IDENTITY_FORM_ATTR =
        S3AwsQueryProtocolHandler.class.getName() + ".webIdentityFormBody";

    private static final String IAM_NS = "https://iam.amazonaws.com/doc/2010-05-08/";
    private static final String STS_NS = "https://sts.amazonaws.com/doc/2011-06-15/";
    private static final String SNS_NS = "http://sns.amazonaws.com/doc/2010-03-31/";
    private static final JsonMapper JSON = JsonMapper.builder().build();
    private static final Set<String> STATIC_IAM_ADMINS = Set.of("main", "iam", "tenant", "iamroot", "iamaltroot");

    private final S3SigV4Verifier verifier;
    private final S3AwsQueryIdentityStore store;
    private final S3SecurityAuthorizer authorizer;

    public S3AwsQueryProtocolHandler(
            S3SigV4Verifier verifier,
            S3AwsQueryIdentityStore store,
            S3SecurityAuthorizer authorizer) {
        this.verifier = verifier;
        this.store = store;
        this.authorizer = authorizer;
    }

    public static boolean isSignedAwsQueryRequest(ServerRequest request) {
        String auth = request.headers().firstHeader(HttpHeaders.AUTHORIZATION);
        if (auth == null || auth.isBlank()) {
            return false;
        }
        return auth.contains("/iam/aws4_request")
            || auth.contains("/sts/aws4_request")
            || auth.contains("/sns/aws4_request");
    }

    public static boolean isTaggedWebIdentityRequest(ServerRequest request) {
        return request.attribute(WEB_IDENTITY_FORM_ATTR).isPresent();
    }

    public Mono<ServerResponse> handle(ServerRequest request) {
        Object preBuffered = request.attribute(WEB_IDENTITY_FORM_ATTR).orElse(null);
        Mono<byte[]> bodyMono = preBuffered instanceof String s
            ? Mono.just(s.getBytes(StandardCharsets.UTF_8))
            : DataBufferUtils.join(request.bodyToFlux(DataBuffer.class), 1024 * 1024)
                .map(buf -> {
                    byte[] bytes = new byte[buf.readableByteCount()];
                    try {
                        buf.read(bytes);
                    } finally {
                        DataBufferUtils.release(buf);
                    }
                    return bytes;
                })
                .defaultIfEmpty(new byte[0]);

        return bodyMono.flatMap(rawBytes -> {
            String bodyStr = new String(rawBytes, StandardCharsets.UTF_8);
            Map<String, String> params = parseFormAndQuery(request, bodyStr);
            String action = params.getOrDefault("Action", "");
            if ("AssumeRoleWithWebIdentity".equals(action)) {
                return handleAssumeRoleWithWebIdentity(params);
            }
            S3SigV4Verifier.VerificationResult auth = verifier.verifyQueryRequest(request.exchange().getRequest(), rawBytes);
            if (!auth.allowed()) {
                HttpStatus status = "ExpiredToken".equals(auth.errorCode())
                    ? HttpStatus.BAD_REQUEST
                    : HttpStatus.FORBIDDEN;
                String errCode = "InvalidAccessKeyId".equals(auth.errorCode())
                    ? "InvalidClientTokenId"
                    : auth.errorCode();
                return queryError(status, serviceNamespace(request), errCode, auth.message());
            }
            String callerPrincipal = auth.principal();
            String callerArn = auth.principalArn() != null ? auth.principalArn() : "";
            String callerAccount = auth.accountId() != null ? auth.accountId() : "";
            String callerAccessKey = auth.accessKey();
            Caller caller = new Caller(callerPrincipal, callerArn, callerAccount, callerAccessKey);

            return switch (action) {
                // STS
                case "GetCallerIdentity" -> handleGetCallerIdentity(caller);
                case "GetSessionToken" -> handleGetSessionToken(caller, params);
                case "AssumeRole" -> handleAssumeRole(caller, params);
                // SNS
                case "CreateTopic" -> handleSnsCreateTopic(caller, params);
                case "ListTopics" -> handleSnsListTopics(caller);
                case "SetTopicAttributes" -> handleSnsSetTopicAttributes(caller, params);
                case "GetTopicAttributes" -> handleSnsGetTopicAttributes(caller, params);
                case "DeleteTopic" -> handleSnsDeleteTopic(caller, params);
                // IAM Users & Keys
                case "GetUser" -> handleGetUser(caller, params);
                case "CreateUser" -> handleCreateUser(caller, params);
                case "UpdateUser" -> handleUpdateUser(caller, params);
                case "DeleteUser" -> handleDeleteUser(caller, params);
                case "ListUsers" -> handleListUsers(caller, params);
                case "CreateAccessKey" -> handleCreateAccessKey(caller, params);
                case "UpdateAccessKey" -> handleUpdateAccessKey(caller, params);
                case "DeleteAccessKey" -> handleDeleteAccessKey(caller, params);
                case "ListAccessKeys" -> handleListAccessKeys(caller, params);
                case "GetAccountSummary" -> handleGetAccountSummary(caller);
                // IAM User Policies
                case "PutUserPolicy" -> handlePutUserPolicy(caller, params);
                case "GetUserPolicy" -> handleGetUserPolicy(caller, params);
                case "DeleteUserPolicy" -> handleDeleteUserPolicy(caller, params);
                case "ListUserPolicies" -> handleListUserPolicies(caller, params);
                case "AttachUserPolicy" -> handleAttachUserPolicy(caller, params);
                case "DetachUserPolicy" -> handleDetachUserPolicy(caller, params);
                case "ListAttachedUserPolicies" -> handleListAttachedUserPolicies(caller, params);
                // IAM Groups & Group Policies
                case "CreateGroup" -> handleCreateGroup(caller, params);
                case "GetGroup" -> handleGetGroup(caller, params);
                case "UpdateGroup" -> handleUpdateGroup(caller, params);
                case "DeleteGroup" -> handleDeleteGroup(caller, params);
                case "ListGroups" -> handleListGroups(caller, params);
                case "AddUserToGroup" -> handleAddUserToGroup(caller, params);
                case "RemoveUserFromGroup" -> handleRemoveUserFromGroup(caller, params);
                case "ListGroupsForUser" -> handleListGroupsForUser(caller, params);
                case "PutGroupPolicy" -> handlePutGroupPolicy(caller, params);
                case "GetGroupPolicy" -> handleGetGroupPolicy(caller, params);
                case "DeleteGroupPolicy" -> handleDeleteGroupPolicy(caller, params);
                case "ListGroupPolicies" -> handleListGroupPolicies(caller, params);
                case "AttachGroupPolicy" -> handleAttachGroupPolicy(caller, params);
                case "DetachGroupPolicy" -> handleDetachGroupPolicy(caller, params);
                case "ListAttachedGroupPolicies" -> handleListAttachedGroupPolicies(caller, params);
                // IAM Roles & Role Policies
                case "CreateRole" -> handleCreateRole(caller, params);
                case "GetRole" -> handleGetRole(caller, params);
                case "UpdateRole" -> handleUpdateRole(caller, params);
                case "DeleteRole" -> handleDeleteRole(caller, params);
                case "ListRoles" -> handleListRoles(caller, params);
                case "PutRolePolicy" -> handlePutRolePolicy(caller, params);
                case "GetRolePolicy" -> handleGetRolePolicy(caller, params);
                case "DeleteRolePolicy" -> handleDeleteRolePolicy(caller, params);
                case "ListRolePolicies" -> handleListRolePolicies(caller, params);
                case "AttachRolePolicy" -> handleAttachRolePolicy(caller, params);
                case "DetachRolePolicy" -> handleDetachRolePolicy(caller, params);
                case "ListAttachedRolePolicies" -> handleListAttachedRolePolicies(caller, params);
                // IAM OIDC Providers
                case "CreateOpenIDConnectProvider" -> handleCreateOidcProvider(caller, params);
                case "GetOpenIDConnectProvider" -> handleGetOidcProvider(caller, params);
                case "DeleteOpenIDConnectProvider" -> handleDeleteOidcProvider(caller, params);
                case "ListOpenIDConnectProviders" -> handleListOidcProviders(caller);
                case "AddClientIDToOpenIDConnectProvider" -> handleAddClientIdToOidc(caller, params);
                case "RemoveClientIDFromOpenIDConnectProvider" -> handleRemoveClientIdFromOidc(caller, params);
                case "UpdateOpenIDConnectProviderThumbprint" -> handleUpdateOidcThumbprint(caller, params);
                default -> queryError(HttpStatus.BAD_REQUEST, serviceNamespace(request),
                    "InvalidAction", "Unsupported Action: " + action);
            };
        });
    }

    private record Caller(String principal, String arn, String accountId, String accessKey) {}

    private boolean isAuthorizedForIamOrSns(Caller caller, String action, String resourceArn) {
        if (store.isRootUser(caller.arn())) {
            return true;
        }
        StsSessionMeta sts = store.findStsSession(caller.accessKey());
        boolean isDynamic = (sts != null && sts.assumedRole())
            || store.isDynamicIamUser(caller.principal(), caller.arn(), caller.accountId())
            || !STATIC_IAM_ADMINS.contains(caller.principal());
        S3IamPolicyEngine.PolicyEvalContext ctx = new S3IamPolicyEngine.PolicyEvalContext(
            caller.principal(),
            caller.accessKey(),
            caller.arn(),
            caller.accountId(),
            true,
            action,
            "",
            "",
            null,
            false,
            Map.of("sts:authentication", List.of(Boolean.toString(sts != null))));
        S3IamPolicyEngine.PolicyDecision decision = evaluateActionOnResource(caller, action, resourceArn, ctx);
        if (decision == S3IamPolicyEngine.PolicyDecision.EXPLICIT_DENY) {
            return false;
        }
        if (decision == S3IamPolicyEngine.PolicyDecision.EXPLICIT_ALLOW) {
            return true;
        }
        return !isDynamic;
    }

    private S3IamPolicyEngine.PolicyDecision evaluateActionOnResource(
            Caller caller, String action, String resourceArn, S3IamPolicyEngine.PolicyEvalContext baseCtx) {
        List<String> policies = store.identityPoliciesForCaller(
            caller.accessKey(), caller.principal(), caller.arn(), caller.accountId());
        boolean allowed = false;
        for (String policyJson : policies) {
            S3IamPolicyEngine.PolicyDecision d = evaluateCustomResourcePolicy(policyJson, action, resourceArn, baseCtx);
            if (d == S3IamPolicyEngine.PolicyDecision.EXPLICIT_DENY) {
                return S3IamPolicyEngine.PolicyDecision.EXPLICIT_DENY;
            }
            if (d == S3IamPolicyEngine.PolicyDecision.EXPLICIT_ALLOW) {
                allowed = true;
            }
        }
        return allowed ? S3IamPolicyEngine.PolicyDecision.EXPLICIT_ALLOW : S3IamPolicyEngine.PolicyDecision.IMPLICIT_DENY;
    }

    private static S3IamPolicyEngine.PolicyDecision evaluateCustomResourcePolicy(
            String policyJson, String action, String resourceArn, S3IamPolicyEngine.PolicyEvalContext ctx) {
        if (policyJson == null || policyJson.isBlank()) return S3IamPolicyEngine.PolicyDecision.IMPLICIT_DENY;
        try {
            JsonNode doc = JSON.readTree(policyJson);
            JsonNode stmts = doc.path("Statement");
            List<JsonNode> list = new ArrayList<>();
            if (stmts.isObject()) list.add(stmts);
            else if (stmts.isArray()) stmts.forEach(list::add);
            boolean allowed = false;
            for (JsonNode stmt : list) {
                String eff = stmt.path("Effect").asString("");
                if (!matchesStringList(stmt.get("Action"), action, true)) continue;
                if (stmt.has("Resource") && !matchesStringList(stmt.get("Resource"), resourceArn, false)) continue;
                if (stmt.has("Condition") && !evalConditions(stmt.get("Condition"), ctx)) continue;
                if ("Deny".equalsIgnoreCase(eff)) return S3IamPolicyEngine.PolicyDecision.EXPLICIT_DENY;
                if ("Allow".equalsIgnoreCase(eff)) allowed = true;
            }
            return allowed ? S3IamPolicyEngine.PolicyDecision.EXPLICIT_ALLOW : S3IamPolicyEngine.PolicyDecision.IMPLICIT_DENY;
        } catch (Exception e) {
            return S3IamPolicyEngine.PolicyDecision.IMPLICIT_DENY;
        }
    }

    private static boolean evalConditions(JsonNode condNode, S3IamPolicyEngine.PolicyEvalContext ctx) {
        if (condNode == null || condNode.isNull() || condNode.isEmpty()) return true;
        // Delegate full condition evaluation to S3IamPolicyEngine by wrapping in a synthetic policy
        try {
            String synth = "{\"Version\":\"2012-10-17\",\"Statement\":[{\"Effect\":\"Allow\",\"Action\":\"*\",\"Resource\":\"*\",\"Condition\":"
                + JSON.writeValueAsString(condNode) + "}]}";
            return S3IamPolicyEngine.evaluateIamPolicy(synth, ctx) == S3IamPolicyEngine.PolicyDecision.EXPLICIT_ALLOW;
        } catch (Exception e) {
            return false;
        }
    }

    // ─────────────────────────────────────────────────────
    //  STS Operations
    // ─────────────────────────────────────────────────────

    private Mono<ServerResponse> handleGetCallerIdentity(Caller caller) {
        String xml = "<GetCallerIdentityResponse xmlns=\"" + STS_NS + "\">"
            + "<GetCallerIdentityResult>"
            + "<Arn>" + esc(caller.arn()) + "</Arn>"
            + "<UserId>" + esc(caller.principal()) + "</UserId>"
            + "<Account>" + esc(caller.accountId()) + "</Account>"
            + "</GetCallerIdentityResult>"
            + metaXml()
            + "</GetCallerIdentityResponse>";
        return okXml(xml);
    }

    private Mono<ServerResponse> handleGetSessionToken(Caller caller, Map<String, String> params) {
        int duration = parseInt(params.get("DurationSeconds"), 3600);
        if (duration < 1) duration = 3600;
        String ak = S3AwsQueryIdentityStore.randomId("ASIA");
        String sk = S3AwsQueryIdentityStore.randomSecret();
        String token = "MGTSTS2." + UUID.randomUUID().toString().replace("-", "");
        Instant exp = Instant.now().plusSeconds(duration);
        StsSessionMeta meta = new StsSessionMeta(
            ak, caller.principal(), caller.accountId(), false,
            null, null, null, caller.arn(), null, Map.of());
        store.registerStsSession(meta, sk, token, exp);
        String xml = "<GetSessionTokenResponse xmlns=\"" + STS_NS + "\">"
            + "<GetSessionTokenResult>"
            + credentialsXml(ak, sk, token, exp)
            + "</GetSessionTokenResult>"
            + metaXml()
            + "</GetSessionTokenResponse>";
        return okXml(xml);
    }

    private Mono<ServerResponse> handleAssumeRole(Caller caller, Map<String, String> params) {
        // Role chaining is disallowed when caller is already an assumed-role session
        StsSessionMeta callerSts = store.findStsSession(caller.accessKey());
        if (callerSts != null && callerSts.assumedRole()) {
            return queryError(HttpStatus.FORBIDDEN, STS_NS, "AccessDenied",
                "Role chaining is not supported");
        }
        String roleArn = params.get("RoleArn");
        String sessionName = params.getOrDefault("RoleSessionName", "session");
        String sessionPolicy = params.get("Policy");
        int duration = parseInt(params.get("DurationSeconds"), 3600);
        if (duration < 1) duration = 3600;

        IamRole role = store.findRoleByArn(roleArn);
        if (role == null) {
            return queryError(HttpStatus.NOT_FOUND, STS_NS, "NoSuchEntity",
                "The role with ARN " + roleArn + " cannot be found.");
        }

        // Evaluate role trust policy & caller identity policy
        boolean trustAllows = evaluateTrustPolicyForAwsPrincipal(role.assumeRolePolicyDocument, caller);
        boolean callerIsDynamic = store.isDynamicIamUser(caller.principal(), caller.arn(), caller.accountId());
        boolean sameAccount = !role.accountId.isEmpty() && role.accountId.equals(caller.accountId());
        S3IamPolicyEngine.PolicyEvalContext assumeCtx = new S3IamPolicyEngine.PolicyEvalContext(
            caller.principal(), caller.accessKey(), caller.arn(), caller.accountId(),
            true, "sts:AssumeRole", "", "", null, false, Map.of());
        S3IamPolicyEngine.PolicyDecision callerIdDecision =
            evaluateActionOnResource(caller, "sts:AssumeRole", role.arn(), assumeCtx);
        if (callerIdDecision == S3IamPolicyEngine.PolicyDecision.EXPLICIT_DENY) {
            return queryError(HttpStatus.FORBIDDEN, STS_NS, "AccessDenied", "Not authorized to perform sts:AssumeRole");
        }
        boolean allowed;
        if (!callerIsDynamic) {
            allowed = trustAllows;
        } else if (sameAccount) {
            // Same account: either trust policy OR caller identity policy can grant AssumeRole
            allowed = trustAllows || callerIdDecision == S3IamPolicyEngine.PolicyDecision.EXPLICIT_ALLOW;
        } else {
            // Cross account: BOTH trust policy AND caller identity policy must allow AssumeRole
            allowed = trustAllows && callerIdDecision == S3IamPolicyEngine.PolicyDecision.EXPLICIT_ALLOW;
        }
        if (!allowed) {
            return queryError(HttpStatus.FORBIDDEN, STS_NS, "AccessDenied",
                "Not authorized to perform sts:AssumeRole on " + role.arn());
        }

        String ak = S3AwsQueryIdentityStore.randomId("ASIA");
        String sk = S3AwsQueryIdentityStore.randomSecret();
        String token = "MGTSTS2." + UUID.randomUUID().toString().replace("-", "");
        Instant exp = Instant.now().plusSeconds(duration);
        String assumedRoleArn = "arn:aws:sts::" + role.accountId + ":assumed-role/" + role.roleName + "/" + sessionName;
        String assumedRoleId = role.roleId + ":" + sessionName;
        String principalId = role.accountId.isEmpty() ? assumedRoleId : role.accountId;
        StsSessionMeta meta = new StsSessionMeta(
            ak, assumedRoleId, role.accountId, true,
            role.accountId, role.roleName, role.arn(), assumedRoleArn, sessionPolicy, Map.of());
        store.registerStsSession(meta, sk, token, exp);

        String xml = "<AssumeRoleResponse xmlns=\"" + STS_NS + "\">"
            + "<AssumeRoleResult>"
            + "<AssumedRoleUser>"
            + "<AssumedRoleId>" + esc(assumedRoleId) + "</AssumedRoleId>"
            + "<Arn>" + esc(assumedRoleArn) + "</Arn>"
            + "</AssumedRoleUser>"
            + credentialsXml(ak, sk, token, exp)
            + "<PackedPolicySize>0</PackedPolicySize>"
            + "</AssumeRoleResult>"
            + metaXml()
            + "</AssumeRoleResponse>";
        return okXml(xml);
    }

    private Mono<ServerResponse> handleAssumeRoleWithWebIdentity(Map<String, String> params) {
        String roleArn = params.get("RoleArn");
        String sessionName = params.getOrDefault("RoleSessionName", "web-identity-session");
        String webIdentityToken = params.get("WebIdentityToken");
        String sessionPolicy = params.get("Policy");
        int duration = parseInt(params.get("DurationSeconds"), 3600);
        if (duration < 1) duration = 3600;

        IamRole role = store.findRoleByArn(roleArn);
        if (role == null) {
            return queryError(HttpStatus.NOT_FOUND, STS_NS, "NoSuchEntity",
                "The role with ARN " + roleArn + " cannot be found.");
        }
        JsonNode claims = parseJwtPayload(webIdentityToken);
        if (claims == null) {
            return queryError(HttpStatus.FORBIDDEN, STS_NS, "InvalidIdentityToken",
                "Invalid WebIdentityToken");
        }
        String iss = claims.path("iss").asString("");
        String sub = claims.path("sub").asString("");
        String aud = claims.path("aud").asString("");
        String azp = claims.path("azp").asString("");
        String issuerHostPath = S3AwsQueryIdentityStore.stripUrlScheme(iss);

        OidcProvider accountProvider = store.findOidcProviderForIssuer(role.accountId, issuerHostPath);
        boolean isGlobalFallback = (accountProvider == null);
        if (accountProvider != null && !accountProvider.clientIds.isEmpty()) {
            boolean audMatch = accountProvider.clientIds.contains(aud)
                || (!azp.isBlank() && accountProvider.clientIds.contains(azp));
            if (!audMatch) {
                return queryError(HttpStatus.FORBIDDEN, STS_NS, "InvalidIdentityToken",
                    "Token audience does not match OIDC provider ClientIDList");
            }
        }

        // Extract principal tags from JWT claims (top-level custom attributes like Department)
        Map<String, List<String>> principalTags = extractJwtPrincipalTags(claims);

        // Build trust-policy condition context
        Map<String, List<String>> conds = new LinkedHashMap<>();
        if (!issuerHostPath.isBlank()) {
            if (!aud.isBlank()) {
                conds.put(issuerHostPath.toLowerCase(Locale.ROOT) + ":app_id", List.of(aud));
                conds.put(issuerHostPath.toLowerCase(Locale.ROOT) + ":aud", List.of(aud));
            }
            if (!sub.isBlank()) {
                conds.put(issuerHostPath.toLowerCase(Locale.ROOT) + ":sub", List.of(sub));
            }
            if (!azp.isBlank()) {
                conds.put(issuerHostPath.toLowerCase(Locale.ROOT) + ":azp", List.of(azp));
            }
        }
        List<String> reqTagKeys = new ArrayList<>();
        principalTags.forEach((k, vals) -> {
            reqTagKeys.add(k);
            conds.put("aws:requesttag/" + k.toLowerCase(Locale.ROOT), vals);
            conds.put("aws:principaltag/" + k.toLowerCase(Locale.ROOT), vals);
        });
        if (!reqTagKeys.isEmpty()) {
            conds.put("aws:tagkeys", reqTagKeys);
        }
        role.tags.forEach((k, vals) ->
            conds.put("iam:resourcetag/" + k.toLowerCase(Locale.ROOT), vals));

        String effectiveFederatedPrincipal = isGlobalFallback
            ? issuerHostPath
            : accountProvider.arn;
        if (!evaluateWebIdentityTrustPolicy(role.assumeRolePolicyDocument, effectiveFederatedPrincipal, isGlobalFallback, conds)) {
            return queryError(HttpStatus.FORBIDDEN, STS_NS, "AccessDenied",
                "Not authorized to perform sts:AssumeRoleWithWebIdentity");
        }

        String ak = S3AwsQueryIdentityStore.randomId("ASIA");
        String sk = S3AwsQueryIdentityStore.randomSecret();
        String token = "MGTSTS2." + UUID.randomUUID().toString().replace("-", "");
        Instant exp = Instant.now().plusSeconds(duration);
        String assumedRoleArn = "arn:aws:sts::" + role.accountId + ":assumed-role/" + role.roleName + "/" + sessionName;
        String assumedRoleId = role.roleId + ":" + sessionName;
        StsSessionMeta meta = new StsSessionMeta(
            ak, assumedRoleId, role.accountId, true,
            role.accountId, role.roleName, role.arn(), assumedRoleArn, sessionPolicy, principalTags);
        store.registerStsSession(meta, sk, token, exp);

        String xml = "<AssumeRoleWithWebIdentityResponse xmlns=\"" + STS_NS + "\">"
            + "<AssumeRoleWithWebIdentityResult>"
            + "<SubjectFromWebIdentityToken>" + esc(sub) + "</SubjectFromWebIdentityToken>"
            + "<Audience>" + esc(aud) + "</Audience>"
            + "<AssumedRoleUser>"
            + "<AssumedRoleId>" + esc(assumedRoleId) + "</AssumedRoleId>"
            + "<Arn>" + esc(assumedRoleArn) + "</Arn>"
            + "</AssumedRoleUser>"
            + credentialsXml(ak, sk, token, exp)
            + "<Provider>" + esc(iss) + "</Provider>"
            + "</AssumeRoleWithWebIdentityResult>"
            + metaXml()
            + "</AssumeRoleWithWebIdentityResponse>";
        return okXml(xml);
    }

    private boolean evaluateTrustPolicyForAwsPrincipal(String trustJson, Caller caller) {
        if (trustJson == null || trustJson.isBlank()) return false;
        try {
            JsonNode doc = JSON.readTree(trustJson);
            JsonNode stmts = doc.path("Statement");
            List<JsonNode> list = new ArrayList<>();
            if (stmts.isObject()) list.add(stmts);
            else if (stmts.isArray()) stmts.forEach(list::add);
            boolean allowed = false;
            String callerCanon = S3AclSupport.canonicalIdFor(caller.principal());
            for (JsonNode stmt : list) {
                String eff = stmt.path("Effect").asString("");
                if (!matchesStringList(stmt.get("Action"), "sts:AssumeRole", true)) continue;
                JsonNode pNode = stmt.get("Principal");
                if (pNode == null) continue;
                List<String> awsPrincipals = new ArrayList<>();
                if (pNode.isString()) awsPrincipals.add(pNode.asString());
                else if (pNode.isObject() && pNode.has("AWS")) {
                    awsPrincipals.addAll(extractList(pNode.get("AWS")));
                }
                boolean matched = false;
                for (String p : awsPrincipals) {
                    if ("*".equals(p)
                            || p.equals(caller.arn())
                            || p.equals(caller.accountId())
                            || (!caller.accountId().isBlank() && p.equals("arn:aws:iam::" + caller.accountId() + ":root"))
                            || p.equals("arn:aws:iam:::user/" + callerCanon)) {
                        matched = true;
                        break;
                    }
                }
                if (!matched) continue;
                if ("Deny".equalsIgnoreCase(eff)) return false;
                if ("Allow".equalsIgnoreCase(eff)) allowed = true;
            }
            return allowed;
        } catch (Exception e) {
            return false;
        }
    }

    private boolean evaluateWebIdentityTrustPolicy(
            String trustJson,
            String effectiveFederatedPrincipal,
            boolean isGlobalFallback,
            Map<String, List<String>> conds) {
        if (trustJson == null || trustJson.isBlank()) return false;
        try {
            JsonNode doc = JSON.readTree(trustJson);
            JsonNode stmts = doc.path("Statement");
            List<JsonNode> list = new ArrayList<>();
            if (stmts.isObject()) list.add(stmts);
            else if (stmts.isArray()) stmts.forEach(list::add);
            S3IamPolicyEngine.PolicyEvalContext ctx = new S3IamPolicyEngine.PolicyEvalContext(
                "federated", null, effectiveFederatedPrincipal, null, true,
                "sts:AssumeRoleWithWebIdentity", "", "", null, false, conds);
            boolean allowed = false;
            for (JsonNode stmt : list) {
                String eff = stmt.path("Effect").asString("");
                if (!matchesStringList(stmt.get("Action"), "sts:AssumeRoleWithWebIdentity", true)) continue;
                JsonNode pNode = stmt.get("Principal");
                if (pNode == null || !pNode.isObject() || !pNode.has("Federated")) continue;
                List<String> feds = extractList(pNode.get("Federated"));
                boolean matched = false;
                for (String f : feds) {
                    if (isGlobalFallback) {
                        // Global fallback only matches bare URL (no arn:aws:iam::... prefix)
                        if (!f.startsWith("arn:") && f.equalsIgnoreCase(effectiveFederatedPrincipal)) {
                            matched = true;
                            break;
                        }
                    } else {
                        // Account-scoped provider only matches exact account ARN (bare URL fails!)
                        if (f.startsWith("arn:") && f.equalsIgnoreCase(effectiveFederatedPrincipal)) {
                            matched = true;
                            break;
                        }
                    }
                }
                if (!matched) continue;
                if (stmt.has("Condition") && !evalConditions(stmt.get("Condition"), ctx)) continue;
                if ("Deny".equalsIgnoreCase(eff)) return false;
                if ("Allow".equalsIgnoreCase(eff)) allowed = true;
            }
            return allowed;
        } catch (Exception e) {
            return false;
        }
    }

    private static JsonNode parseJwtPayload(String jwt) {
        if (jwt == null || jwt.isBlank()) return null;
        String[] parts = jwt.split("\\.");
        if (parts.length < 2) return null;
        try {
            byte[] decoded = Base64.getUrlDecoder().decode(parts[1]);
            JsonNode node = JSON.readTree(decoded);
            return node != null && node.isObject() ? node : null;
        } catch (Exception e) {
            return null;
        }
    }

    private static Map<String, List<String>> extractJwtPrincipalTags(JsonNode claims) {
        Set<String> standard = Set.of("iss", "sub", "aud", "azp", "exp", "iat", "nbf", "jti", "typ");
        Map<String, List<String>> tags = new LinkedHashMap<>();
        for (var entry : claims.properties()) {
            String key = entry.getKey();
            if (standard.contains(key.toLowerCase(Locale.ROOT))) continue;
            JsonNode val = entry.getValue();
            if ("https://aws.amazon.com/tags".equals(key) && val.isObject()) {
                JsonNode pt = val.get("principal_tags");
                if (pt != null && pt.isObject()) {
                    for (var te : pt.properties()) {
                        List<String> vals = extractList(te.getValue());
                        if (!vals.isEmpty()) tags.put(te.getKey(), vals);
                    }
                }
            } else {
                List<String> vals = extractList(val);
                if (!vals.isEmpty()) tags.put(key, vals);
            }
        }
        return tags;
    }

    // ─────────────────────────────────────────────────────
    //  SNS Operations
    // ─────────────────────────────────────────────────────

    private Mono<ServerResponse> handleSnsCreateTopic(Caller caller, Map<String, String> params) {
        if (!isAuthorizedForIamOrSns(caller, "sns:CreateTopic", "*")) {
            return queryError(HttpStatus.FORBIDDEN, SNS_NS, "AuthorizationError", "Not authorized");
        }
        String name = params.get("Name");
        SnsTopic t = store.createOrGetTopic(caller.accountId(), name);
        String xml = "<CreateTopicResponse xmlns=\"" + SNS_NS + "\">"
            + "<CreateTopicResult><TopicArn>" + esc(t.topicArn) + "</TopicArn></CreateTopicResult>"
            + metaXml()
            + "</CreateTopicResponse>";
        return okXml(xml);
    }

    private Mono<ServerResponse> handleSnsListTopics(Caller caller) {
        if (!isAuthorizedForIamOrSns(caller, "sns:ListTopics", "*")) {
            return queryError(HttpStatus.FORBIDDEN, SNS_NS, "AuthorizationError", "Not authorized");
        }
        StringBuilder sb = new StringBuilder();
        sb.append("<ListTopicsResponse xmlns=\"").append(SNS_NS).append("\"><ListTopicsResult><Topics>");
        for (SnsTopic t : store.listTopics(caller.accountId())) {
            sb.append("<member><TopicArn>").append(esc(t.topicArn)).append("</TopicArn></member>");
        }
        sb.append("</Topics></ListTopicsResult>").append(metaXml()).append("</ListTopicsResponse>");
        return okXml(sb.toString());
    }

    private Mono<ServerResponse> handleSnsSetTopicAttributes(Caller caller, Map<String, String> params) {
        String arn = params.get("TopicArn");
        SnsTopic t = store.findTopic(arn);
        if (t == null) {
            return queryError(HttpStatus.NOT_FOUND, SNS_NS, "NotFound", "Topic does not exist");
        }
        if (!t.accountId.equals(caller.accountId())) {
            return queryError(HttpStatus.FORBIDDEN, SNS_NS, "AuthorizationError", "Not authorized");
        }
        String attrName = params.get("AttributeName");
        String attrVal = params.getOrDefault("AttributeValue", "");
        if (attrName != null && !attrName.isBlank()) {
            t.attributes.put(attrName, attrVal);
        }
        return okXml("<SetTopicAttributesResponse xmlns=\"" + SNS_NS + "\">" + metaXml() + "</SetTopicAttributesResponse>");
    }

    private Mono<ServerResponse> handleSnsGetTopicAttributes(Caller caller, Map<String, String> params) {
        String arn = params.get("TopicArn");
        SnsTopic t = store.findTopic(arn);
        if (t == null) {
            return queryError(HttpStatus.NOT_FOUND, SNS_NS, "NotFound", "Topic does not exist");
        }
        if (!t.accountId.equals(caller.accountId())) {
            return queryError(HttpStatus.FORBIDDEN, SNS_NS, "AuthorizationError", "Not authorized");
        }
        StringBuilder sb = new StringBuilder();
        sb.append("<GetTopicAttributesResponse xmlns=\"").append(SNS_NS).append("\"><GetTopicAttributesResult><Attributes>");
        t.attributes.forEach((k, v) -> sb.append("<entry><key>").append(esc(k)).append("</key><value>")
            .append(esc(v)).append("</value></entry>"));
        sb.append("</Attributes></GetTopicAttributesResult>").append(metaXml()).append("</GetTopicAttributesResponse>");
        return okXml(sb.toString());
    }

    private Mono<ServerResponse> handleSnsDeleteTopic(Caller caller, Map<String, String> params) {
        String arn = params.get("TopicArn");
        SnsTopic t = store.findTopic(arn);
        if (t != null && !t.accountId.equals(caller.accountId())) {
            return queryError(HttpStatus.FORBIDDEN, SNS_NS, "AuthorizationError", "Not authorized");
        }
        store.deleteTopic(arn);
        return okXml("<DeleteTopicResponse xmlns=\"" + SNS_NS + "\">" + metaXml() + "</DeleteTopicResponse>");
    }

    // ─────────────────────────────────────────────────────
    //  IAM User & Access Key Operations
    // ─────────────────────────────────────────────────────

    private Mono<ServerResponse> handleGetUser(Caller caller, Map<String, String> params) {
        String userName = params.get("UserName");
        if (userName == null || userName.isBlank()) {
            if (store.isRootUser(caller.arn())) {
                String xml = "<GetUserResponse xmlns=\"" + IAM_NS + "\"><GetUserResult><User>"
                    + "<Path>/</Path>"
                    + "<UserName>" + esc(caller.accountId()) + "</UserName>"
                    + "<UserId>" + esc(caller.accountId()) + "</UserId>"
                    + "<Arn>" + esc(caller.arn()) + "</Arn>"
                    + "<CreateDate>" + isoNow(Instant.EPOCH.plusSeconds(86400)) + "</CreateDate>"
                    + "</User></GetUserResult>" + metaXml() + "</GetUserResponse>";
                return okXml(xml);
            }
            IamUser self = store.findUserForCaller(caller.principal(), caller.arn(), caller.accountId());
            if (self == null) {
                return queryError(HttpStatus.NOT_FOUND, IAM_NS, "NoSuchEntity", "User not found");
            }
            return okXml("<GetUserResponse xmlns=\"" + IAM_NS + "\"><GetUserResult>"
                + userXml(self) + "</GetUserResult>" + metaXml() + "</GetUserResponse>");
        }
        IamUser u = store.findUser(caller.accountId(), userName);
        if (u == null) {
            return queryError(HttpStatus.NOT_FOUND, IAM_NS, "NoSuchEntity", "The user with name " + userName + " cannot be found.");
        }
        return okXml("<GetUserResponse xmlns=\"" + IAM_NS + "\"><GetUserResult>"
            + userXml(u) + "</GetUserResult>" + metaXml() + "</GetUserResponse>");
    }

    private Mono<ServerResponse> handleCreateUser(Caller caller, Map<String, String> params) {
        String userName = params.get("UserName");
        String path = params.get("Path");
        IamUser created = store.createUser(caller.accountId(), userName, path);
        if (created == null) {
            return queryError(HttpStatus.CONFLICT, IAM_NS, "EntityAlreadyExists",
                "User with name " + userName + " already exists.");
        }
        return okXml("<CreateUserResponse xmlns=\"" + IAM_NS + "\"><CreateUserResult>"
            + userXml(created) + "</CreateUserResult>" + metaXml() + "</CreateUserResponse>");
    }

    private Mono<ServerResponse> handleUpdateUser(Caller caller, Map<String, String> params) {
        try {
            boolean ok = store.updateUser(caller.accountId(), params.get("UserName"),
                params.get("NewUserName"), params.get("NewPath"));
            if (!ok) {
                return queryError(HttpStatus.NOT_FOUND, IAM_NS, "NoSuchEntity", "User not found");
            }
            return okXml("<UpdateUserResponse xmlns=\"" + IAM_NS + "\">" + metaXml() + "</UpdateUserResponse>");
        } catch (IllegalStateException conflict) {
            return queryError(HttpStatus.CONFLICT, IAM_NS, "EntityAlreadyExists", "User already exists");
        }
    }

    private Mono<ServerResponse> handleDeleteUser(Caller caller, Map<String, String> params) {
        String err = store.deleteUser(caller.accountId(), params.get("UserName"));
        if ("NoSuchEntity".equals(err)) {
            return queryError(HttpStatus.NOT_FOUND, IAM_NS, "NoSuchEntity", "User not found");
        }
        if ("DeleteConflict".equals(err)) {
            return queryError(HttpStatus.CONFLICT, IAM_NS, "DeleteConflict",
                "Cannot delete entity, must detach all policies and remove keys first.");
        }
        return okXml("<DeleteUserResponse xmlns=\"" + IAM_NS + "\">" + metaXml() + "</DeleteUserResponse>");
    }

    private Mono<ServerResponse> handleListUsers(Caller caller, Map<String, String> params) {
        List<IamUser> all = store.listUsers(caller.accountId(), params.get("PathPrefix"));
        PageSlice<IamUser> page = paginate(all, params);
        StringBuilder sb = new StringBuilder();
        sb.append("<ListUsersResponse xmlns=\"").append(IAM_NS).append("\"><ListUsersResult><Users>");
        for (IamUser u : page.items) {
            sb.append("<member>")
                .append("<Path>").append(esc(u.path)).append("</Path>")
                .append("<UserName>").append(esc(u.userName)).append("</UserName>")
                .append("<UserId>").append(esc(u.userId)).append("</UserId>")
                .append("<Arn>").append(esc(u.arn())).append("</Arn>")
                .append("<CreateDate>").append(isoNow(u.createDate)).append("</CreateDate>")
                .append("</member>");
        }
        sb.append("</Users><IsTruncated>").append(page.truncated).append("</IsTruncated>");
        if (page.nextMarker != null) {
            sb.append("<Marker>").append(esc(page.nextMarker)).append("</Marker>");
        }
        sb.append("</ListUsersResult>").append(metaXml()).append("</ListUsersResponse>");
        return okXml(sb.toString());
    }

    private Mono<ServerResponse> handleCreateAccessKey(Caller caller, Map<String, String> params) {
        String userName = params.get("UserName");
        AccessKeyEntry ak = store.createAccessKey(caller.accountId(), userName, caller.principal(), caller.arn());
        if (ak == null) {
            return queryError(HttpStatus.NOT_FOUND, IAM_NS, "NoSuchEntity", "User not found");
        }
        String xml = "<CreateAccessKeyResponse xmlns=\"" + IAM_NS + "\"><CreateAccessKeyResult><AccessKey>"
            + (userName != null && !userName.isBlank() ? "<UserName>" + esc(userName) + "</UserName>" : "")
            + "<AccessKeyId>" + esc(ak.accessKeyId) + "</AccessKeyId>"
            + "<Status>" + esc(ak.status) + "</Status>"
            + "<SecretAccessKey>" + esc(ak.secretAccessKey) + "</SecretAccessKey>"
            + "<CreateDate>" + isoNow(ak.createDate) + "</CreateDate>"
            + "</AccessKey></CreateAccessKeyResult>" + metaXml() + "</CreateAccessKeyResponse>";
        return okXml(xml);
    }

    private Mono<ServerResponse> handleUpdateAccessKey(Caller caller, Map<String, String> params) {
        boolean ok = store.updateAccessKey(caller.accountId(), params.get("UserName"),
            params.get("AccessKeyId"), params.getOrDefault("Status", "Active"));
        if (!ok) {
            return queryError(HttpStatus.NOT_FOUND, IAM_NS, "NoSuchEntity", "Access key or user not found");
        }
        return okXml("<UpdateAccessKeyResponse xmlns=\"" + IAM_NS + "\">" + metaXml() + "</UpdateAccessKeyResponse>");
    }

    private Mono<ServerResponse> handleDeleteAccessKey(Caller caller, Map<String, String> params) {
        boolean ok = store.deleteAccessKey(caller.accountId(), params.get("UserName"), params.get("AccessKeyId"));
        if (!ok) {
            return queryError(HttpStatus.NOT_FOUND, IAM_NS, "NoSuchEntity", "Access key or user not found");
        }
        return okXml("<DeleteAccessKeyResponse xmlns=\"" + IAM_NS + "\">" + metaXml() + "</DeleteAccessKeyResponse>");
    }

    private Mono<ServerResponse> handleListAccessKeys(Caller caller, Map<String, String> params) {
        String userName = params.get("UserName");
        List<AccessKeyEntry> all = store.listAccessKeys(caller.accountId(), userName);
        if (all == null) {
            return queryError(HttpStatus.NOT_FOUND, IAM_NS, "NoSuchEntity", "User not found");
        }
        PageSlice<AccessKeyEntry> page = paginate(all, params);
        StringBuilder sb = new StringBuilder();
        sb.append("<ListAccessKeysResponse xmlns=\"").append(IAM_NS).append("\"><ListAccessKeysResult><AccessKeyMetadata>");
        for (AccessKeyEntry ak : page.items) {
            sb.append("<member>");
            if (userName != null && !userName.isBlank()) {
                sb.append("<UserName>").append(esc(userName)).append("</UserName>");
            }
            sb.append("<AccessKeyId>").append(esc(ak.accessKeyId)).append("</AccessKeyId>")
                .append("<Status>").append(esc(ak.status)).append("</Status>")
                .append("<CreateDate>").append(isoNow(ak.createDate)).append("</CreateDate>")
                .append("</member>");
        }
        sb.append("</AccessKeyMetadata><IsTruncated>").append(page.truncated).append("</IsTruncated>");
        if (page.nextMarker != null) {
            sb.append("<Marker>").append(esc(page.nextMarker)).append("</Marker>");
        }
        sb.append("</ListAccessKeysResult>").append(metaXml()).append("</ListAccessKeysResponse>");
        return okXml(sb.toString());
    }

    private Mono<ServerResponse> handleGetAccountSummary(Caller caller) {
        if (!isAuthorizedForIamOrSns(caller, "iam:GetAccountSummary", "*")) {
            return queryError(HttpStatus.FORBIDDEN, IAM_NS, "AccessDenied", "Not authorized");
        }
        String acct = caller.accountId();
        Map<String, Integer> map = new LinkedHashMap<>();
        map.put("Users", store.countUsers(acct));
        map.put("Groups", store.countGroups(acct));
        map.put("Roles", store.countRoles(acct));
        map.put("UsersQuota", 5000);
        map.put("GroupsQuota", 300);
        map.put("RolesQuota", 1000);
        map.put("AccessKeysPerUserQuota", 2);
        StringBuilder sb = new StringBuilder();
        sb.append("<GetAccountSummaryResponse xmlns=\"").append(IAM_NS).append("\"><GetAccountSummaryResult><SummaryMap>");
        map.forEach((k, v) -> sb.append("<entry><key>").append(k).append("</key><value>").append(v).append("</value></entry>"));
        sb.append("</SummaryMap></GetAccountSummaryResult>").append(metaXml()).append("</GetAccountSummaryResponse>");
        return okXml(sb.toString());
    }

    // ─────────────────────────────────────────────────────
    //  IAM User Policy Operations
    // ─────────────────────────────────────────────────────

    private Mono<ServerResponse> handlePutUserPolicy(Caller caller, Map<String, String> params) {
        String userName = params.get("UserName");
        String policyName = params.get("PolicyName");
        String policyDoc = params.get("PolicyDocument");
        String validationErr = S3AwsQueryIdentityStore.validateIdentityPolicyDocument(policyName, policyDoc);
        if (validationErr != null) {
            return queryError(HttpStatus.BAD_REQUEST, IAM_NS, "MalformedPolicyDocument", validationErr);
        }
        IamUser u = store.findUser(caller.accountId(), userName);
        if (u == null) {
            return queryError(HttpStatus.NOT_FOUND, IAM_NS, "NoSuchEntity", "User not found");
        }
        if (!isAuthorizedForIamOrSns(caller, "iam:PutUserPolicy", u.arn())) {
            return queryError(HttpStatus.FORBIDDEN, IAM_NS, "AccessDenied", "Not authorized");
        }
        synchronized (store) {
            u.inlinePolicies.put(policyName, policyDoc);
        }
        return okXml("<PutUserPolicyResponse xmlns=\"" + IAM_NS + "\">" + metaXml() + "</PutUserPolicyResponse>");
    }

    private Mono<ServerResponse> handleGetUserPolicy(Caller caller, Map<String, String> params) {
        String userName = params.get("UserName");
        String policyName = params.get("PolicyName");
        IamUser u = store.findUser(caller.accountId(), userName);
        if (u == null) {
            return queryError(HttpStatus.NOT_FOUND, IAM_NS, "NoSuchEntity", "User not found");
        }
        if (!isAuthorizedForIamOrSns(caller, "iam:GetUserPolicy", u.arn())) {
            return queryError(HttpStatus.FORBIDDEN, IAM_NS, "AccessDenied", "Not authorized");
        }
        String doc;
        synchronized (store) {
            doc = u.inlinePolicies.get(policyName);
        }
        if (doc == null) {
            return queryError(HttpStatus.NOT_FOUND, IAM_NS, "NoSuchEntity", "Policy not found");
        }
        String xml = "<GetUserPolicyResponse xmlns=\"" + IAM_NS + "\"><GetUserPolicyResult>"
            + "<UserName>" + esc(u.userName) + "</UserName>"
            + "<PolicyName>" + esc(policyName) + "</PolicyName>"
            + "<PolicyDocument>" + encodePolicyDoc(doc) + "</PolicyDocument>"
            + "</GetUserPolicyResult>" + metaXml() + "</GetUserPolicyResponse>";
        return okXml(xml);
    }

    private Mono<ServerResponse> handleDeleteUserPolicy(Caller caller, Map<String, String> params) {
        String userName = params.get("UserName");
        String policyName = params.get("PolicyName");
        IamUser u = store.findUser(caller.accountId(), userName);
        if (u == null) {
            return queryError(HttpStatus.NOT_FOUND, IAM_NS, "NoSuchEntity", "User not found");
        }
        if (!isAuthorizedForIamOrSns(caller, "iam:DeleteUserPolicy", u.arn())) {
            return queryError(HttpStatus.FORBIDDEN, IAM_NS, "AccessDenied", "Not authorized");
        }
        String removed;
        synchronized (store) {
            removed = u.inlinePolicies.remove(policyName);
        }
        if (removed == null) {
            return queryError(HttpStatus.NOT_FOUND, IAM_NS, "NoSuchEntity", "Policy not found");
        }
        return okXml("<DeleteUserPolicyResponse xmlns=\"" + IAM_NS + "\">" + metaXml() + "</DeleteUserPolicyResponse>");
    }

    private Mono<ServerResponse> handleListUserPolicies(Caller caller, Map<String, String> params) {
        String userName = params.get("UserName");
        IamUser u = store.findUser(caller.accountId(), userName);
        if (u == null) {
            return queryError(HttpStatus.NOT_FOUND, IAM_NS, "NoSuchEntity", "User not found");
        }
        if (!isAuthorizedForIamOrSns(caller, "iam:ListUserPolicies", u.arn())) {
            return queryError(HttpStatus.FORBIDDEN, IAM_NS, "AccessDenied", "Not authorized");
        }
        List<String> names;
        synchronized (store) {
            names = new ArrayList<>(u.inlinePolicies.keySet());
        }
        return listPolicyNamesXml("ListUserPolicies", names);
    }

    private Mono<ServerResponse> handleAttachUserPolicy(Caller caller, Map<String, String> params) {
        IamUser u = store.findUser(caller.accountId(), params.get("UserName"));
        if (u == null) return queryError(HttpStatus.NOT_FOUND, IAM_NS, "NoSuchEntity", "User not found");
        String pArn = params.get("PolicyArn");
        synchronized (store) {
            u.attachedManagedPolicies.add(pArn);
        }
        return okXml("<AttachUserPolicyResponse xmlns=\"" + IAM_NS + "\">" + metaXml() + "</AttachUserPolicyResponse>");
    }

    private Mono<ServerResponse> handleDetachUserPolicy(Caller caller, Map<String, String> params) {
        IamUser u = store.findUser(caller.accountId(), params.get("UserName"));
        if (u == null) return queryError(HttpStatus.NOT_FOUND, IAM_NS, "NoSuchEntity", "User not found");
        boolean removed;
        synchronized (store) {
            removed = u.attachedManagedPolicies.remove(params.get("PolicyArn"));
        }
        if (!removed) return queryError(HttpStatus.NOT_FOUND, IAM_NS, "NoSuchEntity", "Policy not attached");
        return okXml("<DetachUserPolicyResponse xmlns=\"" + IAM_NS + "\">" + metaXml() + "</DetachUserPolicyResponse>");
    }

    private Mono<ServerResponse> handleListAttachedUserPolicies(Caller caller, Map<String, String> params) {
        IamUser u = store.findUser(caller.accountId(), params.get("UserName"));
        if (u == null) return queryError(HttpStatus.NOT_FOUND, IAM_NS, "NoSuchEntity", "User not found");
        List<String> arns;
        synchronized (store) {
            arns = new ArrayList<>(u.attachedManagedPolicies);
        }
        return listAttachedPoliciesXml("ListAttachedUserPolicies", arns);
    }

    // ─────────────────────────────────────────────────────
    //  IAM Group & Group Policy Operations
    // ─────────────────────────────────────────────────────

    private Mono<ServerResponse> handleCreateGroup(Caller caller, Map<String, String> params) {
        IamGroup g = store.createGroup(caller.accountId(), params.get("GroupName"), params.get("Path"));
        if (g == null) {
            return queryError(HttpStatus.CONFLICT, IAM_NS, "EntityAlreadyExists", "Group already exists");
        }
        return okXml("<CreateGroupResponse xmlns=\"" + IAM_NS + "\"><CreateGroupResult>"
            + groupXml(g) + "</CreateGroupResult>" + metaXml() + "</CreateGroupResponse>");
    }

    private Mono<ServerResponse> handleGetGroup(Caller caller, Map<String, String> params) {
        IamGroup g = store.findGroup(caller.accountId(), params.get("GroupName"));
        if (g == null) return queryError(HttpStatus.NOT_FOUND, IAM_NS, "NoSuchEntity", "Group not found");
        List<IamUser> members = store.groupMembers(g);
        StringBuilder sb = new StringBuilder();
        sb.append("<GetGroupResponse xmlns=\"").append(IAM_NS).append("\"><GetGroupResult>")
            .append(groupXml(g)).append("<Users>");
        for (IamUser u : members) {
            sb.append("<member>")
                .append("<Path>").append(esc(u.path)).append("</Path>")
                .append("<UserName>").append(esc(u.userName)).append("</UserName>")
                .append("<UserId>").append(esc(u.userId)).append("</UserId>")
                .append("<Arn>").append(esc(u.arn())).append("</Arn>")
                .append("<CreateDate>").append(isoNow(u.createDate)).append("</CreateDate>")
                .append("</member>");
        }
        sb.append("</Users><IsTruncated>false</IsTruncated></GetGroupResult>").append(metaXml()).append("</GetGroupResponse>");
        return okXml(sb.toString());
    }

    private Mono<ServerResponse> handleUpdateGroup(Caller caller, Map<String, String> params) {
        try {
            boolean ok = store.updateGroup(caller.accountId(), params.get("GroupName"),
                params.get("NewGroupName"), params.get("NewPath"));
            if (!ok) return queryError(HttpStatus.NOT_FOUND, IAM_NS, "NoSuchEntity", "Group not found");
            return okXml("<UpdateGroupResponse xmlns=\"" + IAM_NS + "\">" + metaXml() + "</UpdateGroupResponse>");
        } catch (IllegalStateException conflict) {
            return queryError(HttpStatus.CONFLICT, IAM_NS, "EntityAlreadyExists", "Group already exists");
        }
    }

    private Mono<ServerResponse> handleDeleteGroup(Caller caller, Map<String, String> params) {
        String err = store.deleteGroup(caller.accountId(), params.get("GroupName"));
        if ("NoSuchEntity".equals(err)) return queryError(HttpStatus.NOT_FOUND, IAM_NS, "NoSuchEntity", "Group not found");
        if ("DeleteConflict".equals(err)) return queryError(HttpStatus.CONFLICT, IAM_NS, "DeleteConflict", "Group not empty");
        return okXml("<DeleteGroupResponse xmlns=\"" + IAM_NS + "\">" + metaXml() + "</DeleteGroupResponse>");
    }

    private Mono<ServerResponse> handleListGroups(Caller caller, Map<String, String> params) {
        List<IamGroup> all = store.listGroups(caller.accountId(), params.get("PathPrefix"));
        PageSlice<IamGroup> page = paginate(all, params);
        StringBuilder sb = new StringBuilder();
        sb.append("<ListGroupsResponse xmlns=\"").append(IAM_NS).append("\"><ListGroupsResult><Groups>");
        for (IamGroup g : page.items) {
            sb.append("<member>")
                .append("<Path>").append(esc(g.path)).append("</Path>")
                .append("<GroupName>").append(esc(g.groupName)).append("</GroupName>")
                .append("<GroupId>").append(esc(g.groupId)).append("</GroupId>")
                .append("<Arn>").append(esc(g.arn())).append("</Arn>")
                .append("<CreateDate>").append(isoNow(g.createDate)).append("</CreateDate>")
                .append("</member>");
        }
        sb.append("</Groups><IsTruncated>").append(page.truncated).append("</IsTruncated>");
        if (page.nextMarker != null) sb.append("<Marker>").append(esc(page.nextMarker)).append("</Marker>");
        sb.append("</ListGroupsResult>").append(metaXml()).append("</ListGroupsResponse>");
        return okXml(sb.toString());
    }

    private Mono<ServerResponse> handleAddUserToGroup(Caller caller, Map<String, String> params) {
        if (!store.addUserToGroup(caller.accountId(), params.get("GroupName"), params.get("UserName"))) {
            return queryError(HttpStatus.NOT_FOUND, IAM_NS, "NoSuchEntity", "Group or user not found");
        }
        return okXml("<AddUserToGroupResponse xmlns=\"" + IAM_NS + "\">" + metaXml() + "</AddUserToGroupResponse>");
    }

    private Mono<ServerResponse> handleRemoveUserFromGroup(Caller caller, Map<String, String> params) {
        if (!store.removeUserFromGroup(caller.accountId(), params.get("GroupName"), params.get("UserName"))) {
            return queryError(HttpStatus.NOT_FOUND, IAM_NS, "NoSuchEntity", "Group or user not found");
        }
        return okXml("<RemoveUserFromGroupResponse xmlns=\"" + IAM_NS + "\">" + metaXml() + "</RemoveUserFromGroupResponse>");
    }

    private Mono<ServerResponse> handleListGroupsForUser(Caller caller, Map<String, String> params) {
        List<IamGroup> groups = store.listGroupsForUser(caller.accountId(), params.get("UserName"));
        if (groups == null) return queryError(HttpStatus.NOT_FOUND, IAM_NS, "NoSuchEntity", "User not found");
        StringBuilder sb = new StringBuilder();
        sb.append("<ListGroupsForUserResponse xmlns=\"").append(IAM_NS).append("\"><ListGroupsForUserResult><Groups>");
        for (IamGroup g : groups) {
            sb.append("<member>")
                .append("<Path>").append(esc(g.path)).append("</Path>")
                .append("<GroupName>").append(esc(g.groupName)).append("</GroupName>")
                .append("<GroupId>").append(esc(g.groupId)).append("</GroupId>")
                .append("<Arn>").append(esc(g.arn())).append("</Arn>")
                .append("<CreateDate>").append(isoNow(g.createDate)).append("</CreateDate>")
                .append("</member>");
        }
        sb.append("</Groups><IsTruncated>false</IsTruncated></ListGroupsForUserResult>").append(metaXml()).append("</ListGroupsForUserResponse>");
        return okXml(sb.toString());
    }

    private Mono<ServerResponse> handlePutGroupPolicy(Caller caller, Map<String, String> params) {
        IamGroup g = store.findGroup(caller.accountId(), params.get("GroupName"));
        if (g == null) return queryError(HttpStatus.NOT_FOUND, IAM_NS, "NoSuchEntity", "Group not found");
        synchronized (store) {
            g.inlinePolicies.put(params.get("PolicyName"), params.get("PolicyDocument"));
        }
        return okXml("<PutGroupPolicyResponse xmlns=\"" + IAM_NS + "\">" + metaXml() + "</PutGroupPolicyResponse>");
    }

    private Mono<ServerResponse> handleGetGroupPolicy(Caller caller, Map<String, String> params) {
        IamGroup g = store.findGroup(caller.accountId(), params.get("GroupName"));
        if (g == null) return queryError(HttpStatus.NOT_FOUND, IAM_NS, "NoSuchEntity", "Group not found");
        String policyName = params.get("PolicyName");
        String doc;
        synchronized (store) {
            doc = g.inlinePolicies.get(policyName);
        }
        if (doc == null) return queryError(HttpStatus.NOT_FOUND, IAM_NS, "NoSuchEntity", "Policy not found");
        String xml = "<GetGroupPolicyResponse xmlns=\"" + IAM_NS + "\"><GetGroupPolicyResult>"
            + "<GroupName>" + esc(g.groupName) + "</GroupName>"
            + "<PolicyName>" + esc(policyName) + "</PolicyName>"
            + "<PolicyDocument>" + encodePolicyDoc(doc) + "</PolicyDocument>"
            + "</GetGroupPolicyResult>" + metaXml() + "</GetGroupPolicyResponse>";
        return okXml(xml);
    }

    private Mono<ServerResponse> handleDeleteGroupPolicy(Caller caller, Map<String, String> params) {
        IamGroup g = store.findGroup(caller.accountId(), params.get("GroupName"));
        if (g == null) return queryError(HttpStatus.NOT_FOUND, IAM_NS, "NoSuchEntity", "Group not found");
        String removed;
        synchronized (store) {
            removed = g.inlinePolicies.remove(params.get("PolicyName"));
        }
        if (removed == null) return queryError(HttpStatus.NOT_FOUND, IAM_NS, "NoSuchEntity", "Policy not found");
        return okXml("<DeleteGroupPolicyResponse xmlns=\"" + IAM_NS + "\">" + metaXml() + "</DeleteGroupPolicyResponse>");
    }

    private Mono<ServerResponse> handleListGroupPolicies(Caller caller, Map<String, String> params) {
        IamGroup g = store.findGroup(caller.accountId(), params.get("GroupName"));
        if (g == null) return queryError(HttpStatus.NOT_FOUND, IAM_NS, "NoSuchEntity", "Group not found");
        List<String> names;
        synchronized (store) {
            names = new ArrayList<>(g.inlinePolicies.keySet());
        }
        return listPolicyNamesXml("ListGroupPolicies", names);
    }

    private Mono<ServerResponse> handleAttachGroupPolicy(Caller caller, Map<String, String> params) {
        IamGroup g = store.findGroup(caller.accountId(), params.get("GroupName"));
        if (g == null) return queryError(HttpStatus.NOT_FOUND, IAM_NS, "NoSuchEntity", "Group not found");
        synchronized (store) {
            g.attachedManagedPolicies.add(params.get("PolicyArn"));
        }
        return okXml("<AttachGroupPolicyResponse xmlns=\"" + IAM_NS + "\">" + metaXml() + "</AttachGroupPolicyResponse>");
    }

    private Mono<ServerResponse> handleDetachGroupPolicy(Caller caller, Map<String, String> params) {
        IamGroup g = store.findGroup(caller.accountId(), params.get("GroupName"));
        if (g == null) return queryError(HttpStatus.NOT_FOUND, IAM_NS, "NoSuchEntity", "Group not found");
        boolean removed;
        synchronized (store) {
            removed = g.attachedManagedPolicies.remove(params.get("PolicyArn"));
        }
        if (!removed) return queryError(HttpStatus.NOT_FOUND, IAM_NS, "NoSuchEntity", "Policy not attached");
        return okXml("<DetachGroupPolicyResponse xmlns=\"" + IAM_NS + "\">" + metaXml() + "</DetachGroupPolicyResponse>");
    }

    private Mono<ServerResponse> handleListAttachedGroupPolicies(Caller caller, Map<String, String> params) {
        IamGroup g = store.findGroup(caller.accountId(), params.get("GroupName"));
        if (g == null) return queryError(HttpStatus.NOT_FOUND, IAM_NS, "NoSuchEntity", "Group not found");
        List<String> arns;
        synchronized (store) {
            arns = new ArrayList<>(g.attachedManagedPolicies);
        }
        return listAttachedPoliciesXml("ListAttachedGroupPolicies", arns);
    }

    // ─────────────────────────────────────────────────────
    //  IAM Role & Role Policy Operations
    // ─────────────────────────────────────────────────────

    private Mono<ServerResponse> handleCreateRole(Caller caller, Map<String, String> params) {
        String roleName = params.get("RoleName");
        String path = params.get("Path");
        String assumeDoc = params.get("AssumeRolePolicyDocument");
        String desc = params.get("Description");
        int maxDur = parseInt(params.get("MaxSessionDuration"), 3600);
        Map<String, List<String>> tags = extractTagsFromParams(params);
        IamRole r = store.createRole(caller.accountId(), roleName, path, assumeDoc, desc, maxDur, tags);
        if (r == null) {
            return queryError(HttpStatus.CONFLICT, IAM_NS, "EntityAlreadyExists", "Role already exists");
        }
        return okXml("<CreateRoleResponse xmlns=\"" + IAM_NS + "\"><CreateRoleResult>"
            + roleXml(r, false) + "</CreateRoleResult>" + metaXml() + "</CreateRoleResponse>");
    }

    private Mono<ServerResponse> handleGetRole(Caller caller, Map<String, String> params) {
        IamRole r = store.findRole(caller.accountId(), params.get("RoleName"));
        if (r == null) return queryError(HttpStatus.NOT_FOUND, IAM_NS, "NoSuchEntity", "Role not found");
        if (!isAuthorizedForIamOrSns(caller, "iam:GetRole", r.arn())) {
            return queryError(HttpStatus.FORBIDDEN, IAM_NS, "AccessDenied", "Not authorized");
        }
        return okXml("<GetRoleResponse xmlns=\"" + IAM_NS + "\"><GetRoleResult>"
            + roleXml(r, true) + "</GetRoleResult>" + metaXml() + "</GetRoleResponse>");
    }

    private Mono<ServerResponse> handleUpdateRole(Caller caller, Map<String, String> params) {
        IamRole r = store.findRole(caller.accountId(), params.get("RoleName"));
        if (r == null) return queryError(HttpStatus.NOT_FOUND, IAM_NS, "NoSuchEntity", "Role not found");
        synchronized (store) {
            if (params.containsKey("Description")) r.description = params.get("Description");
            if (params.containsKey("MaxSessionDuration")) {
                r.maxSessionDuration = parseInt(params.get("MaxSessionDuration"), r.maxSessionDuration);
            }
        }
        return okXml("<UpdateRoleResponse xmlns=\"" + IAM_NS + "\"><UpdateRoleResult/>" + metaXml() + "</UpdateRoleResponse>");
    }

    private Mono<ServerResponse> handleDeleteRole(Caller caller, Map<String, String> params) {
        String err = store.deleteRole(caller.accountId(), params.get("RoleName"));
        if ("NoSuchEntity".equals(err)) return queryError(HttpStatus.NOT_FOUND, IAM_NS, "NoSuchEntity", "Role not found");
        if ("DeleteConflict".equals(err)) return queryError(HttpStatus.CONFLICT, IAM_NS, "DeleteConflict", "Role has attached policies");
        return okXml("<DeleteRoleResponse xmlns=\"" + IAM_NS + "\">" + metaXml() + "</DeleteRoleResponse>");
    }

    private Mono<ServerResponse> handleListRoles(Caller caller, Map<String, String> params) {
        List<IamRole> all = store.listRoles(caller.accountId(), params.get("PathPrefix"));
        PageSlice<IamRole> page = paginate(all, params);
        StringBuilder sb = new StringBuilder();
        sb.append("<ListRolesResponse xmlns=\"").append(IAM_NS).append("\"><ListRolesResult><Roles>");
        for (IamRole r : page.items) {
            sb.append("<member>")
                .append("<Path>").append(esc(r.path)).append("</Path>")
                .append("<RoleName>").append(esc(r.roleName)).append("</RoleName>")
                .append("<RoleId>").append(esc(r.roleId)).append("</RoleId>")
                .append("<Arn>").append(esc(r.arn())).append("</Arn>")
                .append("<CreateDate>").append(isoNow(r.createDate)).append("</CreateDate>")
                .append("<AssumeRolePolicyDocument>").append(encodePolicyDoc(r.assumeRolePolicyDocument)).append("</AssumeRolePolicyDocument>")
                .append("</member>");
        }
        sb.append("</Roles><IsTruncated>").append(page.truncated).append("</IsTruncated>");
        if (page.nextMarker != null) sb.append("<Marker>").append(esc(page.nextMarker)).append("</Marker>");
        sb.append("</ListRolesResult>").append(metaXml()).append("</ListRolesResponse>");
        return okXml(sb.toString());
    }

    private Mono<ServerResponse> handlePutRolePolicy(Caller caller, Map<String, String> params) {
        IamRole r = store.findRole(caller.accountId(), params.get("RoleName"));
        if (r == null) return queryError(HttpStatus.NOT_FOUND, IAM_NS, "NoSuchEntity", "Role not found");
        synchronized (store) {
            r.inlinePolicies.put(params.get("PolicyName"), params.get("PolicyDocument"));
        }
        return okXml("<PutRolePolicyResponse xmlns=\"" + IAM_NS + "\">" + metaXml() + "</PutRolePolicyResponse>");
    }

    private Mono<ServerResponse> handleGetRolePolicy(Caller caller, Map<String, String> params) {
        IamRole r = store.findRole(caller.accountId(), params.get("RoleName"));
        if (r == null) return queryError(HttpStatus.NOT_FOUND, IAM_NS, "NoSuchEntity", "Role not found");
        String policyName = params.get("PolicyName");
        String doc;
        synchronized (store) {
            doc = r.inlinePolicies.get(policyName);
        }
        if (doc == null) return queryError(HttpStatus.NOT_FOUND, IAM_NS, "NoSuchEntity", "Policy not found");
        String xml = "<GetRolePolicyResponse xmlns=\"" + IAM_NS + "\"><GetRolePolicyResult>"
            + "<RoleName>" + esc(r.roleName) + "</RoleName>"
            + "<PolicyName>" + esc(policyName) + "</PolicyName>"
            + "<PolicyDocument>" + encodePolicyDoc(doc) + "</PolicyDocument>"
            + "</GetRolePolicyResult>" + metaXml() + "</GetRolePolicyResponse>";
        return okXml(xml);
    }

    private Mono<ServerResponse> handleDeleteRolePolicy(Caller caller, Map<String, String> params) {
        IamRole r = store.findRole(caller.accountId(), params.get("RoleName"));
        if (r == null) return queryError(HttpStatus.NOT_FOUND, IAM_NS, "NoSuchEntity", "Role not found");
        String removed;
        synchronized (store) {
            removed = r.inlinePolicies.remove(params.get("PolicyName"));
        }
        if (removed == null) return queryError(HttpStatus.NOT_FOUND, IAM_NS, "NoSuchEntity", "Policy not found");
        return okXml("<DeleteRolePolicyResponse xmlns=\"" + IAM_NS + "\">" + metaXml() + "</DeleteRolePolicyResponse>");
    }

    private Mono<ServerResponse> handleListRolePolicies(Caller caller, Map<String, String> params) {
        IamRole r = store.findRole(caller.accountId(), params.get("RoleName"));
        if (r == null) return queryError(HttpStatus.NOT_FOUND, IAM_NS, "NoSuchEntity", "Role not found");
        List<String> names;
        synchronized (store) {
            names = new ArrayList<>(r.inlinePolicies.keySet());
        }
        return listPolicyNamesXml("ListRolePolicies", names);
    }

    private Mono<ServerResponse> handleAttachRolePolicy(Caller caller, Map<String, String> params) {
        IamRole r = store.findRole(caller.accountId(), params.get("RoleName"));
        if (r == null) return queryError(HttpStatus.NOT_FOUND, IAM_NS, "NoSuchEntity", "Role not found");
        synchronized (store) {
            r.attachedManagedPolicies.add(params.get("PolicyArn"));
        }
        return okXml("<AttachRolePolicyResponse xmlns=\"" + IAM_NS + "\">" + metaXml() + "</AttachRolePolicyResponse>");
    }

    private Mono<ServerResponse> handleDetachRolePolicy(Caller caller, Map<String, String> params) {
        IamRole r = store.findRole(caller.accountId(), params.get("RoleName"));
        if (r == null) return queryError(HttpStatus.NOT_FOUND, IAM_NS, "NoSuchEntity", "Role not found");
        boolean removed;
        synchronized (store) {
            removed = r.attachedManagedPolicies.remove(params.get("PolicyArn"));
        }
        if (!removed) return queryError(HttpStatus.NOT_FOUND, IAM_NS, "NoSuchEntity", "Policy not attached");
        return okXml("<DetachRolePolicyResponse xmlns=\"" + IAM_NS + "\">" + metaXml() + "</DetachRolePolicyResponse>");
    }

    private Mono<ServerResponse> handleListAttachedRolePolicies(Caller caller, Map<String, String> params) {
        IamRole r = store.findRole(caller.accountId(), params.get("RoleName"));
        if (r == null) return queryError(HttpStatus.NOT_FOUND, IAM_NS, "NoSuchEntity", "Role not found");
        List<String> arns;
        synchronized (store) {
            arns = new ArrayList<>(r.attachedManagedPolicies);
        }
        return listAttachedPoliciesXml("ListAttachedRolePolicies", arns);
    }

    // ─────────────────────────────────────────────────────
    //  IAM OIDC Provider Operations
    // ─────────────────────────────────────────────────────

    private Mono<ServerResponse> handleCreateOidcProvider(Caller caller, Map<String, String> params) {
        String url = params.get("Url");
        List<String> clientIds = extractIndexedList(params, "ClientIDList.member.");
        List<String> thumbprints = extractIndexedList(params, "ThumbprintList.member.");
        OidcProvider p = store.createOidcProvider(caller.accountId(), url, clientIds, thumbprints);
        if (p == null) {
            return queryError(HttpStatus.CONFLICT, IAM_NS, "EntityAlreadyExists", "OIDC provider already exists");
        }
        String xml = "<CreateOpenIDConnectProviderResponse xmlns=\"" + IAM_NS + "\">"
            + "<CreateOpenIDConnectProviderResult>"
            + "<OpenIDConnectProviderArn>" + esc(p.arn) + "</OpenIDConnectProviderArn>"
            + "</CreateOpenIDConnectProviderResult>" + metaXml()
            + "</CreateOpenIDConnectProviderResponse>";
        return okXml(xml);
    }

    private Mono<ServerResponse> handleGetOidcProvider(Caller caller, Map<String, String> params) {
        OidcProvider p = store.findOidcProviderByArn(params.get("OpenIDConnectProviderArn"));
        if (p == null) return queryError(HttpStatus.NOT_FOUND, IAM_NS, "NoSuchEntity", "OIDC provider not found");
        StringBuilder sb = new StringBuilder();
        sb.append("<GetOpenIDConnectProviderResponse xmlns=\"").append(IAM_NS).append("\"><GetOpenIDConnectProviderResult>")
            .append("<Url>").append(esc(p.url)).append("</Url><ClientIDList>");
        for (String cid : p.clientIds) {
            sb.append("<member>").append(esc(cid)).append("</member>");
        }
        sb.append("</ClientIDList><ThumbprintList>");
        for (String tp : p.thumbprints) {
            sb.append("<member>").append(esc(tp)).append("</member>");
        }
        sb.append("</ThumbprintList><CreateDate>").append(isoNow(p.createDate)).append("</CreateDate>")
            .append("</GetOpenIDConnectProviderResult>").append(metaXml()).append("</GetOpenIDConnectProviderResponse>");
        return okXml(sb.toString());
    }

    private Mono<ServerResponse> handleDeleteOidcProvider(Caller caller, Map<String, String> params) {
        if (!store.deleteOidcProvider(params.get("OpenIDConnectProviderArn"))) {
            return queryError(HttpStatus.NOT_FOUND, IAM_NS, "NoSuchEntity", "OIDC provider not found");
        }
        return okXml("<DeleteOpenIDConnectProviderResponse xmlns=\"" + IAM_NS + "\">" + metaXml() + "</DeleteOpenIDConnectProviderResponse>");
    }

    private Mono<ServerResponse> handleListOidcProviders(Caller caller) {
        StringBuilder sb = new StringBuilder();
        sb.append("<ListOpenIDConnectProvidersResponse xmlns=\"").append(IAM_NS).append("\"><ListOpenIDConnectProvidersResult><OpenIDConnectProviderList>");
        for (OidcProvider p : store.listOidcProviders(caller.accountId())) {
            sb.append("<member><Arn>").append(esc(p.arn)).append("</Arn></member>");
        }
        sb.append("</OpenIDConnectProviderList></ListOpenIDConnectProvidersResult>").append(metaXml()).append("</ListOpenIDConnectProvidersResponse>");
        return okXml(sb.toString());
    }

    private Mono<ServerResponse> handleAddClientIdToOidc(Caller caller, Map<String, String> params) {
        OidcProvider p = store.findOidcProviderByArn(params.get("OpenIDConnectProviderArn"));
        if (p == null) return queryError(HttpStatus.NOT_FOUND, IAM_NS, "NoSuchEntity", "OIDC provider not found");
        String cid = params.get("ClientID");
        synchronized (store) {
            if (cid != null && !cid.isBlank() && !p.clientIds.contains(cid)) {
                p.clientIds.add(cid);
            }
        }
        return okXml("<AddClientIDToOpenIDConnectProviderResponse xmlns=\"" + IAM_NS + "\">" + metaXml() + "</AddClientIDToOpenIDConnectProviderResponse>");
    }

    private Mono<ServerResponse> handleRemoveClientIdFromOidc(Caller caller, Map<String, String> params) {
        OidcProvider p = store.findOidcProviderByArn(params.get("OpenIDConnectProviderArn"));
        if (p == null) return queryError(HttpStatus.NOT_FOUND, IAM_NS, "NoSuchEntity", "OIDC provider not found");
        synchronized (store) {
            p.clientIds.remove(params.get("ClientID"));
        }
        return okXml("<RemoveClientIDFromOpenIDConnectProviderResponse xmlns=\"" + IAM_NS + "\">" + metaXml() + "</RemoveClientIDFromOpenIDConnectProviderResponse>");
    }

    private Mono<ServerResponse> handleUpdateOidcThumbprint(Caller caller, Map<String, String> params) {
        OidcProvider p = store.findOidcProviderByArn(params.get("OpenIDConnectProviderArn"));
        if (p == null) return queryError(HttpStatus.NOT_FOUND, IAM_NS, "NoSuchEntity", "OIDC provider not found");
        List<String> tps = extractIndexedList(params, "ThumbprintList.member.");
        synchronized (store) {
            p.thumbprints.clear();
            p.thumbprints.addAll(tps);
        }
        return okXml("<UpdateOpenIDConnectProviderThumbprintResponse xmlns=\"" + IAM_NS + "\">" + metaXml() + "</UpdateOpenIDConnectProviderThumbprintResponse>");
    }

    // ─────────────────────────────────────────────────────
    //  XML & Parameter Helpers
    // ─────────────────────────────────────────────────────

    private static Mono<ServerResponse> listPolicyNamesXml(String op, List<String> names) {
        List<String> sorted = new ArrayList<>(names);
        sorted.sort(java.util.Comparator.naturalOrder());
        StringBuilder sb = new StringBuilder();
        sb.append("<").append(op).append("Response xmlns=\"").append(IAM_NS).append("\"><").append(op).append("Result><PolicyNames>");
        for (String n : sorted) {
            sb.append("<member>").append(esc(n)).append("</member>");
        }
        sb.append("</PolicyNames><IsTruncated>false</IsTruncated></").append(op).append("Result>")
            .append(metaXml()).append("</").append(op).append("Response>");
        return okXml(sb.toString());
    }

    private static Mono<ServerResponse> listAttachedPoliciesXml(String op, List<String> arns) {
        StringBuilder sb = new StringBuilder();
        sb.append("<").append(op).append("Response xmlns=\"").append(IAM_NS).append("\"><").append(op).append("Result><AttachedPolicies>");
        for (String arn : arns) {
            int slash = arn.lastIndexOf('/');
            String pName = slash >= 0 ? arn.substring(slash + 1) : arn;
            sb.append("<member><PolicyName>").append(esc(pName)).append("</PolicyName><PolicyArn>")
                .append(esc(arn)).append("</PolicyArn></member>");
        }
        sb.append("</AttachedPolicies><IsTruncated>false</IsTruncated></").append(op).append("Result>")
            .append(metaXml()).append("</").append(op).append("Response>");
        return okXml(sb.toString());
    }

    private static String userXml(IamUser u) {
        return "<User>"
            + "<Path>" + esc(u.path) + "</Path>"
            + "<UserName>" + esc(u.userName) + "</UserName>"
            + "<UserId>" + esc(u.userId) + "</UserId>"
            + "<Arn>" + esc(u.arn()) + "</Arn>"
            + "<CreateDate>" + isoNow(u.createDate) + "</CreateDate>"
            + "</User>";
    }

    private static String groupXml(IamGroup g) {
        return "<Group>"
            + "<Path>" + esc(g.path) + "</Path>"
            + "<GroupName>" + esc(g.groupName) + "</GroupName>"
            + "<GroupId>" + esc(g.groupId) + "</GroupId>"
            + "<Arn>" + esc(g.arn()) + "</Arn>"
            + "<CreateDate>" + isoNow(g.createDate) + "</CreateDate>"
            + "</Group>";
    }

    private static String roleXml(IamRole r, boolean includeDetails) {
        StringBuilder sb = new StringBuilder();
        sb.append("<Role>")
            .append("<Path>").append(esc(r.path)).append("</Path>")
            .append("<RoleName>").append(esc(r.roleName)).append("</RoleName>")
            .append("<RoleId>").append(esc(r.roleId)).append("</RoleId>")
            .append("<Arn>").append(esc(r.arn())).append("</Arn>")
            .append("<CreateDate>").append(isoNow(r.createDate)).append("</CreateDate>")
            .append("<AssumeRolePolicyDocument>").append(encodePolicyDoc(r.assumeRolePolicyDocument)).append("</AssumeRolePolicyDocument>");
        if (includeDetails) {
            if (r.description != null) {
                sb.append("<Description>").append(esc(r.description)).append("</Description>");
            }
            sb.append("<MaxSessionDuration>").append(r.maxSessionDuration).append("</MaxSessionDuration>");
        }
        sb.append("</Role>");
        return sb.toString();
    }

    private static String credentialsXml(String ak, String sk, String token, Instant exp) {
        return "<Credentials>"
            + "<AccessKeyId>" + esc(ak) + "</AccessKeyId>"
            + "<SecretAccessKey>" + esc(sk) + "</SecretAccessKey>"
            + "<SessionToken>" + esc(token) + "</SessionToken>"
            + "<Expiration>" + isoNow(exp) + "</Expiration>"
            + "</Credentials>";
    }

    private static String metaXml() {
        return "<ResponseMetadata><RequestId>" + UUID.randomUUID() + "</RequestId></ResponseMetadata>";
    }

    private static Mono<ServerResponse> okXml(String xml) {
        return ServerResponse.ok().contentType(MediaType.APPLICATION_XML).bodyValue(xml);
    }

    private static Mono<ServerResponse> queryError(HttpStatus status, String ns, String code, String msg) {
        String xml = "<ErrorResponse xmlns=\"" + ns + "\">"
            + "<Error><Type>Sender</Type><Code>" + esc(code) + "</Code><Message>" + esc(msg == null ? code : msg) + "</Message></Error>"
            + "<RequestId>" + UUID.randomUUID() + "</RequestId>"
            + "</ErrorResponse>";
        return ServerResponse.status(status).contentType(MediaType.APPLICATION_XML).bodyValue(xml);
    }

    private static String serviceNamespace(ServerRequest req) {
        String auth = req.headers().firstHeader(HttpHeaders.AUTHORIZATION);
        if (auth != null) {
            if (auth.contains("/sts/aws4_request")) return STS_NS;
            if (auth.contains("/sns/aws4_request")) return SNS_NS;
        }
        return IAM_NS;
    }

    private static String encodePolicyDoc(String doc) {
        if (doc == null) return "";
        return URLEncoder.encode(doc, StandardCharsets.UTF_8).replace("+", "%20");
    }

    private static String isoNow(Instant t) {
        return DateTimeFormatter.ISO_INSTANT.format(t == null ? Instant.now() : t);
    }

    private static String esc(String s) {
        if (s == null) return "";
        return s.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")
            .replace("\"", "&quot;").replace("'", "&apos;");
    }

    private static int parseInt(String val, int def) {
        if (val == null || val.isBlank()) return def;
        try {
            return Integer.parseInt(val.trim());
        } catch (NumberFormatException e) {
            return def;
        }
    }

    private record PageSlice<T>(List<T> items, boolean truncated, String nextMarker) {}

    private static <T> PageSlice<T> paginate(List<T> all, Map<String, String> params) {
        int start = parseInt(params.get("Marker"), 0);
        int max = parseInt(params.get("MaxItems"), 100);
        if (start < 0) start = 0;
        if (max < 1) max = 100;
        if (start >= all.size()) {
            return new PageSlice<>(List.of(), false, null);
        }
        int end = Math.min(all.size(), start + max);
        boolean truncated = end < all.size();
        return new PageSlice<>(all.subList(start, end), truncated, truncated ? String.valueOf(end) : null);
    }

    public static Map<String, String> parseFormAndQuery(ServerRequest request, String body) {
        Map<String, String> out = new LinkedHashMap<>();
        if (request != null) {
            request.queryParams().forEach((k, v) -> {
                if (!v.isEmpty()) out.put(k, v.getFirst());
            });
        }
        parseUrlEncodedInto(body, out);
        return out;
    }

    public static void parseUrlEncodedInto(String body, Map<String, String> out) {
        if (body == null || body.isBlank()) return;
        for (String pair : body.split("&")) {
            if (pair.isEmpty()) continue;
            int eq = pair.indexOf('=');
            String k = URLDecoder.decode(eq >= 0 ? pair.substring(0, eq) : pair, StandardCharsets.UTF_8);
            String v = eq >= 0 ? URLDecoder.decode(pair.substring(eq + 1), StandardCharsets.UTF_8) : "";
            out.put(k, v);
        }
    }

    private static List<String> extractIndexedList(Map<String, String> params, String prefix) {
        Map<Integer, String> ordered = new java.util.TreeMap<>();
        params.forEach((k, v) -> {
            if (k.startsWith(prefix)) {
                int idx = parseInt(k.substring(prefix.length()), -1);
                if (idx >= 0) ordered.put(idx, v);
            }
        });
        return new ArrayList<>(ordered.values());
    }

    private static Map<String, List<String>> extractTagsFromParams(Map<String, String> params) {
        Map<Integer, String> keys = new java.util.TreeMap<>();
        Map<Integer, String> vals = new java.util.TreeMap<>();
        params.forEach((k, v) -> {
            if (k.startsWith("Tags.member.") && k.endsWith(".Key")) {
                int idx = parseInt(k.substring("Tags.member.".length(), k.length() - 4), -1);
                if (idx >= 0) keys.put(idx, v);
            } else if (k.startsWith("Tags.member.") && k.endsWith(".Value")) {
                int idx = parseInt(k.substring("Tags.member.".length(), k.length() - 6), -1);
                if (idx >= 0) vals.put(idx, v);
            }
        });
        Map<String, List<String>> out = new LinkedHashMap<>();
        keys.forEach((idx, k) -> {
            String v = vals.getOrDefault(idx, "");
            out.computeIfAbsent(k, ignored -> new ArrayList<>()).add(v);
        });
        return out;
    }

    private static List<String> extractList(JsonNode node) {
        if (node == null || node.isNull()) return List.of();
        if (node.isString()) return List.of(node.asString());
        if (node.isArray()) {
            List<String> list = new ArrayList<>();
            node.forEach(n -> {
                if (n.isString()) list.add(n.asString());
            });
            return list;
        }
        return List.of();
    }

    private static boolean matchesStringList(JsonNode node, String actual, boolean caseInsensitive) {
        for (String pat : extractList(node)) {
            if (wildcard(pat, actual, caseInsensitive)) return true;
        }
        return false;
    }

    private static boolean wildcard(String pat, String val, boolean ci) {
        if (pat == null || val == null) return false;
        if (ci) {
            pat = pat.toLowerCase(Locale.ROOT);
            val = val.toLowerCase(Locale.ROOT);
        }
        int p = 0, v = 0, star = -1, retry = 0;
        while (v < val.length()) {
            if (p < pat.length() && (pat.charAt(p) == '?' || pat.charAt(p) == val.charAt(v))) {
                p++;
                v++;
            } else if (p < pat.length() && pat.charAt(p) == '*') {
                star = p++;
                retry = v;
            } else if (star >= 0) {
                p = star + 1;
                v = ++retry;
            } else {
                return false;
            }
        }
        while (p < pat.length() && pat.charAt(p) == '*') p++;
        return p == pat.length();
    }
}
