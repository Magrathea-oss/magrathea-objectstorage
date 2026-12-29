package com.example.magrathea.timemachine;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;

/**
 * Generates Apple Bonjour / mDNS ({@code _smb._tcp.local.}, {@code _adisk._tcp.local.},
 * {@code _device-info._tcp.local.}) discovery records conforming to Apple's Time Machine
 * over SMB Network Specification ({@code adVF=0x82}).
 */
public record TimeMachineBonjourDescriptor(
        String serviceInstanceName,
        int smbPort,
        String modelCode,
        Map<String, String> adiskTxtRecords,
        Map<String, String> deviceInfoTxtRecords) {

    public static final String ADISK_SERVICE_TYPE = "_adisk._tcp.local.";
    public static final String SMB_SERVICE_TYPE = "_smb._tcp.local.";
    public static final String DEVICE_INFO_SERVICE_TYPE = "_device-info._tcp.local.";

    public static TimeMachineBonjourDescriptor forBuckets(
            String serverName,
            int smbPort,
            String modelCode,
            List<String> bucketShares) {
        Objects.requireNonNull(serverName, "serverName must not be null");
        String effectiveModel = (modelCode == null || modelCode.isBlank()) ? "MacSamba" : modelCode;
        Map<String, String> adisk = new LinkedHashMap<>();
        // sys=waMa=0,adVF=0x100 tells macOS Time Machine System Settings this host supports SMB Time Machine
        adisk.put("sys", "waMa=0,adVF=0x100");
        List<String> shares = bucketShares == null ? List.of() : new ArrayList<>(bucketShares);
        for (int i = 0; i < shares.size(); i++) {
            String share = shares.get(i);
            String volumeUuid = UUID.nameUUIDFromBytes(("magrathea-tm:" + share).getBytes()).toString().toUpperCase();
            // adVF=0x82 = Time Machine target (0x02) over SMB (0x80)
            adisk.put("dk" + i, "adVN=" + share + ",adVF=0x82,adVU=" + volumeUuid);
        }
        Map<String, String> devInfo = Map.of("model", effectiveModel);
        return new TimeMachineBonjourDescriptor(
                serverName,
                smbPort,
                effectiveModel,
                Map.copyOf(adisk),
                devInfo);
    }
}
