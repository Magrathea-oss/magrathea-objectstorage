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
            .registerPattern("META-INF/services/org.apache.ratis.*")
            .registerPattern("META-INF/services/io.grpc.*")
            .registerPattern("ratis-version.properties")
            .registerPattern("META-INF/build-info.properties");

        registerBouncyCastleHints(hints);
        registerRatisAndGrpcHints(hints, classLoader);
        registerProjectSerializationHints(hints, classLoader);
    }

    private static void registerRatisAndGrpcHints(RuntimeHints hints, ClassLoader classLoader) {
        String[] ratisGrpcTypes = {
            "org.apache.ratis.server.impl.ServerImplUtils",
            "org.apache.ratis.server.storage.StorageImplUtils",
            "org.apache.ratis.client.impl.ClientImplUtils",
            "org.apache.ratis.server.leader.LogAppenderDefault",
            "org.apache.ratis.statemachine.impl.TransactionContextImpl",
            "org.apache.ratis.grpc.server.GrpcLogAppender",
            "org.apache.ratis.grpc.GrpcFactory",
            "org.apache.ratis.client.DisabledDataStreamClientFactory",
            "org.apache.ratis.server.DisabledDataStreamServerFactory",
            "org.apache.ratis.metrics.impl.MetricRegistriesImpl",
            "org.apache.ratis.thirdparty.io.grpc.netty.NettyServerProvider",
            "org.apache.ratis.thirdparty.io.grpc.netty.NettyChannelProvider",
            "org.apache.ratis.thirdparty.io.grpc.netty.UdsNettyChannelProvider",
            "org.apache.ratis.thirdparty.io.grpc.netty.UdsNameResolverProvider",
            "org.apache.ratis.thirdparty.io.grpc.internal.DnsNameResolverProvider",
            "org.apache.ratis.thirdparty.io.grpc.internal.PickFirstLoadBalancerProvider",
            "org.apache.ratis.thirdparty.io.grpc.util.SecretRoundRobinLoadBalancerProvider$Provider",
            "org.apache.ratis.thirdparty.io.grpc.util.OutlierDetectionLoadBalancerProvider",
            "org.apache.ratis.thirdparty.io.grpc.util.RandomSubsettingLoadBalancerProvider",
            "io.grpc.internal.DnsNameResolverProvider",
            "io.grpc.internal.PickFirstLoadBalancerProvider",
            "io.grpc.netty.shaded.io.grpc.netty.NettyServerProvider",
            "io.grpc.netty.shaded.io.grpc.netty.NettyChannelProvider",
            "io.grpc.netty.shaded.io.grpc.netty.UdsNettyChannelProvider",
            "io.grpc.netty.shaded.io.grpc.netty.UdsNameResolverProvider",
            "io.grpc.util.SecretRoundRobinLoadBalancerProvider$Provider",
            "io.grpc.util.OutlierDetectionLoadBalancerProvider",
            "io.grpc.util.RandomSubsettingLoadBalancerProvider",
            "org.apache.ratis.thirdparty.io.netty.channel.socket.nio.NioServerSocketChannel",
            "org.apache.ratis.thirdparty.io.netty.channel.socket.nio.NioSocketChannel",
            "org.apache.ratis.thirdparty.io.netty.channel.epoll.EpollServerSocketChannel",
            "org.apache.ratis.thirdparty.io.netty.channel.epoll.EpollSocketChannel",
            "org.apache.ratis.thirdparty.io.netty.channel.epoll.EpollDomainSocketChannel",
            "org.apache.ratis.thirdparty.io.netty.channel.epoll.EpollServerDomainSocketChannel",
            "org.apache.ratis.thirdparty.io.netty.channel.epoll.EpollDatagramChannel",
            "org.apache.ratis.thirdparty.io.netty.util.internal.NativeLibraryUtil",
            "io.grpc.netty.shaded.io.netty.channel.socket.nio.NioServerSocketChannel",
            "io.grpc.netty.shaded.io.netty.channel.socket.nio.NioSocketChannel",
            "io.grpc.netty.shaded.io.netty.channel.epoll.EpollServerSocketChannel",
            "io.grpc.netty.shaded.io.netty.channel.epoll.EpollSocketChannel"
        };
        for (String typeName : ratisGrpcTypes) {
            hints.reflection().registerType(
                TypeReference.of(typeName),
                MemberCategory.INVOKE_PUBLIC_CONSTRUCTORS,
                MemberCategory.INVOKE_DECLARED_CONSTRUCTORS,
                MemberCategory.INVOKE_PUBLIC_METHODS,
                MemberCategory.INVOKE_DECLARED_METHODS,
                MemberCategory.ACCESS_DECLARED_FIELDS);
        }

        // Netty ResourceLeakDetector.addExclusions(...) inspects declared methods reflectively
        // in static initializers; both shaded Netty copies require declared-method introspection.
        String[] leakExclusionSuffixes = {
            "buffer.AbstractByteBufAllocator",
            "buffer.AdvancedLeakAwareByteBuf",
            "util.ReferenceCountUtil"
        };

        // Shaded Netty/gRPC/Ratis classes using Atomic*FieldUpdater (required because
        // ratis-thirdparty-misc ships unshaded io.netty native-image metadata).
        String[] shadedNettyFieldUpdaterSuffixes = {
            "buffer.AbstractReferenceCountedByteBuf",
            "buffer.AdaptivePoolingAllocator$Chunk",
            "buffer.AdaptivePoolingAllocator$Magazine",
            "buffer.AdaptivePoolingAllocator$SizeClassedChunk",
            "channel.AbstractChannelHandlerContext",
            "channel.ChannelOutboundBuffer",
            "channel.DefaultChannelConfig",
            "channel.DefaultChannelPipeline",
            "channel.local.LocalChannel",
            "channel.unix.FileDescriptor",
            "handler.codec.http2.AbstractHttp2StreamChannel",
            "util.AbstractReferenceCounted",
            "util.DefaultAttributeMap",
            "util.DefaultAttributeMap$DefaultAttribute",
            "util.HashedWheelTimer",
            "util.HashedWheelTimer$HashedWheelTimeout",
            "util.Recycler$DefaultHandle",
            "util.ResourceLeakDetector$DefaultResourceLeak",
            "util.concurrent.ConcurrentSkipListIntObjMultimap",
            "util.concurrent.DefaultPromise",
            "util.concurrent.MpscAtomicIntegerArrayQueue",
            "util.concurrent.SingleThreadEventExecutor",
            "util.internal.shaded.org.jctools.queues.atomic.BaseLinkedAtomicQueueConsumerNodeRef",
            "util.internal.shaded.org.jctools.queues.atomic.BaseLinkedAtomicQueueProducerNodeRef",
            "util.internal.shaded.org.jctools.queues.atomic.BaseMpscLinkedAtomicArrayQueueColdProducerFields",
            "util.internal.shaded.org.jctools.queues.atomic.BaseMpscLinkedAtomicArrayQueueConsumerFields",
            "util.internal.shaded.org.jctools.queues.atomic.BaseMpscLinkedAtomicArrayQueueProducerFields",
            "util.internal.shaded.org.jctools.queues.atomic.MpmcAtomicArrayQueueConsumerIndexField",
            "util.internal.shaded.org.jctools.queues.atomic.MpmcAtomicArrayQueueProducerIndexField",
            "util.internal.shaded.org.jctools.queues.atomic.MpscAtomicArrayQueueConsumerIndexField",
            "util.internal.shaded.org.jctools.queues.atomic.MpscAtomicArrayQueueProducerIndexField",
            "util.internal.shaded.org.jctools.queues.atomic.MpscAtomicArrayQueueProducerLimitField",
            "util.internal.shaded.org.jctools.queues.atomic.unpadded.MpscAtomicUnpaddedArrayQueueConsumerIndexField",
            "util.internal.shaded.org.jctools.queues.atomic.unpadded.MpscAtomicUnpaddedArrayQueueProducerIndexField",
            "util.internal.shaded.org.jctools.queues.atomic.unpadded.MpscAtomicUnpaddedArrayQueueProducerLimitField"
        };
        String[] shadedNettyPrefixes = {
            "org.apache.ratis.thirdparty.io.netty.",
            "io.grpc.netty.shaded.io.netty."
        };
        for (String prefix : shadedNettyPrefixes) {
            for (String suffix : leakExclusionSuffixes) {
                hints.reflection().registerType(
                    TypeReference.of(prefix + suffix),
                    MemberCategory.INVOKE_DECLARED_METHODS);
            }
            for (String suffix : shadedNettyFieldUpdaterSuffixes) {
                hints.reflection().registerType(
                    TypeReference.of(prefix + suffix),
                    MemberCategory.ACCESS_DECLARED_FIELDS,
                    MemberCategory.ACCESS_PUBLIC_FIELDS);
            }
        }
        String[] ratisMiscUpdaters = {
            "org.apache.ratis.thirdparty.com.codahale.metrics.LockFreeExponentiallyDecayingReservoir",
            "org.apache.ratis.thirdparty.com.codahale.metrics.LockFreeExponentiallyDecayingReservoir$State",
            "org.apache.ratis.thirdparty.com.google.common.util.concurrent.AbstractFutureState$AtomicReferenceFieldUpdaterAtomicHelper",
            "org.apache.ratis.thirdparty.com.google.common.util.concurrent.AggregateFutureState",
            "org.apache.ratis.thirdparty.com.google.common.util.concurrent.AtomicDouble",
            "org.apache.ratis.thirdparty.io.grpc.internal.SerializingExecutor"
        };
        for (String typeName : ratisMiscUpdaters) {
            hints.reflection().registerType(
                TypeReference.of(typeName),
                MemberCategory.ACCESS_DECLARED_FIELDS,
                MemberCategory.ACCESS_PUBLIC_FIELDS);
        }

        // Register shaded Ratis Netty handlers for @Skip mask introspection and Ratis protocol
        // exceptions deserialized via Class.forName in GrpcUtil / ClientProtoUtils (no class loading).
        ClassLoader effectiveLoader = classLoader != null ? classLoader : MagratheaNativeRuntimeHints.class.getClassLoader();
        PathMatchingResourcePatternResolver resolver = new PathMatchingResourcePatternResolver(effectiveLoader);
        registerClasspathPackageHints(
            hints,
            resolver,
            "classpath*:org/apache/ratis/thirdparty/io/netty/handler/**/*.class",
            "/org/apache/ratis/thirdparty/",
            MemberCategory.INVOKE_PUBLIC_METHODS);
        registerClasspathPackageHints(
            hints,
            resolver,
            "classpath*:org/apache/ratis/thirdparty/io/netty/channel/**/*.class",
            "/org/apache/ratis/thirdparty/",
            MemberCategory.INVOKE_PUBLIC_METHODS);
        registerClasspathPackageHints(
            hints,
            resolver,
            "classpath*:org/apache/ratis/thirdparty/io/netty/bootstrap/**/*.class",
            "/org/apache/ratis/thirdparty/",
            MemberCategory.INVOKE_PUBLIC_METHODS);
        registerClasspathPackageHints(
            hints,
            resolver,
            "classpath*:org/apache/ratis/thirdparty/io/grpc/netty/**/*.class",
            "/org/apache/ratis/thirdparty/",
            MemberCategory.INVOKE_PUBLIC_METHODS);
        registerClasspathPackageHints(
            hints,
            resolver,
            "classpath*:org/apache/ratis/proto/**/*.class",
            "/org/apache/ratis/",
            MemberCategory.INVOKE_PUBLIC_METHODS,
            MemberCategory.INVOKE_DECLARED_METHODS);
        registerClasspathPackageHints(
            hints,
            resolver,
            "classpath*:org/apache/ratis/protocol/exceptions/**/*.class",
            "/org/apache/ratis/",
            true,
            MemberCategory.INVOKE_PUBLIC_CONSTRUCTORS,
            MemberCategory.INVOKE_DECLARED_CONSTRUCTORS,
            MemberCategory.INVOKE_PUBLIC_METHODS);

        // Ratis GrpcUtil Java-serializes RaftException instances over gRPC trailers.
        String[] ratisSerializableTypes = {
            "java.lang.Throwable",
            "java.lang.Exception",
            "java.lang.RuntimeException",
            "java.lang.Error",
            "java.io.IOException",
            "java.lang.IllegalStateException",
            "java.lang.IllegalArgumentException",
            "java.lang.StackTraceElement",
            "java.util.ArrayList",
            "java.util.Collections$EmptyList",
            "java.util.Collections$UnmodifiableCollection",
            "java.util.Collections$UnmodifiableList",
            "java.util.Collections$UnmodifiableRandomAccessList",
            "java.util.UUID",
            "org.apache.ratis.protocol.RaftPeer",
            "org.apache.ratis.protocol.RaftPeerId",
            "org.apache.ratis.protocol.RaftGroupId",
            "org.apache.ratis.protocol.RaftGroupMemberId",
            "org.apache.ratis.protocol.RaftId",
            "org.apache.ratis.thirdparty.com.google.protobuf.ByteString",
            "org.apache.ratis.thirdparty.com.google.protobuf.ByteString$LiteralByteString"
        };
        for (String typeName : ratisSerializableTypes) {
            hints.serialization().registerType(TypeReference.of(typeName));
        }
        hints.serialization().registerType(StackTraceElement[].class);
    }

    private static void registerClasspathPackageHints(
            RuntimeHints hints,
            PathMatchingResourcePatternResolver resolver,
            String pattern,
            String rootMarker,
            MemberCategory... categories) {
        registerClasspathPackageHints(hints, resolver, pattern, rootMarker, false, categories);
    }

    private static void registerClasspathPackageHints(
            RuntimeHints hints,
            PathMatchingResourcePatternResolver resolver,
            String pattern,
            String rootMarker,
            boolean registerForSerialization,
            MemberCategory... categories) {
        Resource[] resources;
        try {
            resources = resolver.getResources(pattern);
        } catch (IOException ignored) {
            return;
        }
        for (Resource resource : resources) {
            try {
                String path = resource.getURL().toString();
                int bang = path.lastIndexOf("!/");
                String entryPath = bang >= 0 ? path.substring(bang + 1) : path;
                int idx = entryPath.indexOf(rootMarker);
                if (idx < 0 || !entryPath.endsWith(".class")
                        || entryPath.endsWith("/package-info.class")
                        || entryPath.endsWith("/module-info.class")) {
                    continue;
                }
                String className = entryPath.substring(idx + 1, entryPath.length() - ".class".length()).replace('/', '.');
                TypeReference typeRef = TypeReference.of(className);
                hints.reflection().registerType(typeRef, categories);
                if (registerForSerialization) {
                    hints.serialization().registerType(typeRef);
                }
            } catch (IOException ignored) {
                // Skip unreadable resource entries.
            }
        }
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
