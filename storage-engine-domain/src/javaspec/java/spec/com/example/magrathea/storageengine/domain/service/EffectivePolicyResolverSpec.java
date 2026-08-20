package spec.com.example.magrathea.storageengine.domain.service;

import com.example.magrathea.storageengine.domain.valueobject.BucketId;
import com.example.magrathea.storageengine.domain.valueobject.BucketRef;
import com.example.magrathea.storageengine.domain.valueobject.EncryptionAlgorithm;
import com.example.magrathea.storageengine.domain.valueobject.EncryptionMode;
import com.example.magrathea.storageengine.domain.valueobject.EncryptionPolicy;
import com.example.magrathea.storageengine.domain.valueobject.EncryptionRequest;
import com.example.magrathea.storageengine.domain.valueobject.KeyReference;
import com.example.magrathea.storageengine.domain.valueobject.ObjectContentDescriptor;
import com.example.magrathea.storageengine.domain.valueobject.ObjectKey;
import com.example.magrathea.storageengine.domain.valueobject.ObjectMetadataDescriptor;
import com.example.magrathea.storageengine.domain.valueobject.ReplicationConfig;
import com.example.magrathea.storageengine.domain.valueobject.StorageClassId;
import com.example.magrathea.storageengine.domain.valueobject.StoragePolicy;
import com.example.magrathea.storageengine.domain.valueobject.UploadRequestContext;
import java.util.Optional;

/**
 * Spec BDD behavior for {@code EffectivePolicyResolver}: storage-policy CRYPT
 * (authenticated encryption) survives an upload that requests no S3 SSE, while
 * S3 SSE request semantics remain distinct and are not weakened.
 */
public class EffectivePolicyResolverSpec extends EffectivePolicyResolverSpecSupport {

    public void it_preserves_policy_crypt_when_no_sse_is_requested() {
        KeyReference cryptKey = KeyReference.of("key-1");
        StoragePolicy policy = StoragePolicy.of(
                StorageClassId.STANDARD,
                Optional.empty(),
                Optional.empty(),
                Optional.of(EncryptionPolicy.of(EncryptionAlgorithm.AES_GCM, Optional.of(cryptKey))),
                Optional.empty(),
                ReplicationConfig.of(1));

        UploadRequestContext context = uploadContext(EncryptionMode.NONE);

        // A policy that enables authenticated encryption (AES_GCM with a key
        // reference) is preserved as effective encryption even when the upload
        // requests no SSE; the SSE_NONE request must not erase the CRYPT key.
        match(subject().resolve(policy, context).encryption()).shouldReturn(
                Optional.of(EncryptionPolicy.of(EncryptionAlgorithm.AES_GCM, Optional.of(cryptKey))));
    }

    private static UploadRequestContext uploadContext(EncryptionMode mode) {
        return UploadRequestContext.of(
                ObjectKey.of("bucket", "object"),
                BucketRef.of(BucketId.of("bucket-id-1"), "bucket"),
                StorageClassId.STANDARD,
                ObjectContentDescriptor.of("application/octet-stream", 100L),
                ObjectMetadataDescriptor.empty(),
                EncryptionRequest.of(mode, Optional.empty()),
                Optional.empty());
    }
}
