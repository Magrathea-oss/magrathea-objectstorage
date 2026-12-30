package com.example.magrathea.timemachine;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.net.Inet4Address;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.NetworkInterface;
import java.net.SocketAddress;
import java.net.StandardProtocolFamily;
import java.net.StandardSocketOptions;
import java.nio.ByteBuffer;
import java.nio.channels.AsynchronousCloseException;
import java.nio.channels.DatagramChannel;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Enumeration;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.function.Supplier;

/**
 * Pure-Java RFC 6762 (mDNS) and RFC 6763 (DNS-SD) UDP responder advertising Apple Time Machine
 * over SMB ({@code _adisk._tcp.local.} with {@code adVF=0x82}, {@code _smb._tcp.local.}, and
 * {@code _device-info._tcp.local.}) without external native daemons ({@code avahi-daemon} / {@code mDNSResponder}).
 */
public final class TimeMachineMdnsResponder implements AutoCloseable {

    static final String MDNS_IPV4_GROUP = "224.0.0.251";
    static final int MDNS_STANDARD_PORT = 5353;
    static final String DNS_SD_SERVICES_QUERY = "_services._dns-sd._udp.local.";

    static final int TYPE_A = 1;
    static final int TYPE_PTR = 12;
    static final int TYPE_TXT = 16;
    static final int TYPE_SRV = 33;
    static final int TYPE_ANY = 255;
    static final int CLASS_IN = 1;
    static final int CLASS_IN_CACHE_FLUSH = 0x8001;

    private static final int DEFAULT_TTL_SECONDS = 120;

    private final String bindHost;
    private final int configuredPort;
    private final String advertiseIpv4;
    private final Supplier<TimeMachineBonjourDescriptor> descriptorSupplier;

    private volatile DatagramChannel channel;
    private volatile Thread workerThread;
    private volatile boolean running;
    private volatile boolean multicastJoined;

    public TimeMachineMdnsResponder(
            String bindHost,
            int configuredPort,
            String advertiseIpv4,
            Supplier<TimeMachineBonjourDescriptor> descriptorSupplier) {
        this.bindHost = (bindHost == null || bindHost.isBlank()) ? "0.0.0.0" : bindHost;
        this.configuredPort = configuredPort;
        this.advertiseIpv4 = (advertiseIpv4 == null || advertiseIpv4.isBlank()) ? "127.0.0.1" : advertiseIpv4;
        this.descriptorSupplier = Objects.requireNonNull(descriptorSupplier, "descriptorSupplier must not be null");
    }

    public synchronized void start() {
        if (running) {
            return;
        }
        try {
            DatagramChannel ch = DatagramChannel.open(StandardProtocolFamily.INET);
            ch.setOption(StandardSocketOptions.SO_REUSEADDR, true);
            ch.bind(new InetSocketAddress(bindHost, configuredPort));
            int boundPort = ((InetSocketAddress) ch.getLocalAddress()).getPort();
            boolean joined = false;
            if (boundPort == MDNS_STANDARD_PORT) {
                joined = tryJoinMulticastGroup(ch);
            }
            this.channel = ch;
            this.multicastJoined = joined;
            this.running = true;

            Thread listener = Thread.ofPlatform().daemon().name("timemachine-mdns-responder").unstarted(this::listenLoop);
            this.workerThread = listener;
            listener.start();

            if (joined) {
                sendMulticastAnnouncement(DEFAULT_TTL_SECONDS);
            }
        } catch (IOException ioe) {
            // If port 5353 is already held by host avahi-daemon without SO_REUSEPORT, fail gracefully when default 5353
            if (configuredPort == MDNS_STANDARD_PORT) {
                this.running = false;
                return;
            }
            throw new IllegalStateException("Failed to bind TimeMachineMdnsResponder on " + bindHost + ":" + configuredPort, ioe);
        }
    }

    public synchronized void stop() {
        if (!running) {
            return;
        }
        if (multicastJoined) {
            sendMulticastAnnouncement(0);
        }
        running = false;
        multicastJoined = false;
        DatagramChannel closing = this.channel;
        this.channel = null;
        if (closing != null) {
            try {
                closing.close();
            } catch (IOException ignored) {
            }
        }
        Thread worker = this.workerThread;
        this.workerThread = null;
        if (worker != null) {
            worker.interrupt();
            try {
                worker.join(2_000L);
            } catch (InterruptedException ie) {
                Thread.currentThread().interrupt();
            }
        }
    }

    @Override
    public void close() {
        stop();
    }

    public boolean isRunning() {
        return running && channel != null && channel.isOpen();
    }

    public int listeningPort() {
        DatagramChannel ch = this.channel;
        if (ch == null || !ch.isOpen()) {
            throw new IllegalStateException("TimeMachineMdnsResponder is not running");
        }
        try {
            return ((InetSocketAddress) ch.getLocalAddress()).getPort();
        } catch (IOException e) {
            throw new IllegalStateException("Unable to inspect bound mDNS UDP port", e);
        }
    }

    private void listenLoop() {
        ByteBuffer recv = ByteBuffer.allocate(4096);
        while (running) {
            DatagramChannel ch = this.channel;
            if (ch == null || !ch.isOpen()) {
                break;
            }
            recv.clear();
            try {
                SocketAddress sender = ch.receive(recv);
                if (sender == null) {
                    continue;
                }
                recv.flip();
                byte[] packet = new byte[recv.remaining()];
                recv.get(packet);
                byte[] reply = handleDnsQueryPacket(packet, descriptorSupplier.get(), advertiseIpv4, DEFAULT_TTL_SECONDS);
                if (reply != null && reply.length > 0) {
                    ch.send(ByteBuffer.wrap(reply), sender);
                }
            } catch (AsynchronousCloseException closed) {
                break;
            } catch (Exception ignored) {
                // Ignore malformed LAN UDP datagrams and continue serving mDNS discovery.
            }
        }
    }

    private void sendMulticastAnnouncement(int ttlSeconds) {
        DatagramChannel ch = this.channel;
        if (ch == null || !ch.isOpen()) {
            return;
        }
        try {
            TimeMachineBonjourDescriptor descriptor = descriptorSupplier.get();
            if (descriptor == null) {
                return;
            }
            byte[] packet = encodeFullServiceAnnouncement(0, descriptor, advertiseIpv4, ttlSeconds);
            ch.send(ByteBuffer.wrap(packet), new InetSocketAddress(InetAddress.getByName(MDNS_IPV4_GROUP), MDNS_STANDARD_PORT));
        } catch (Exception ignored) {
            // Best-effort LAN multicast announcement.
        }
    }

    private static boolean tryJoinMulticastGroup(DatagramChannel ch) {
        boolean joinedAny = false;
        try {
            InetAddress group = InetAddress.getByName(MDNS_IPV4_GROUP);
            Enumeration<NetworkInterface> ifaces = NetworkInterface.getNetworkInterfaces();
            if (ifaces == null) {
                return false;
            }
            for (NetworkInterface nif : Collections.list(ifaces)) {
                try {
                    if (!nif.isUp() || !nif.supportsMulticast()) {
                        continue;
                    }
                    boolean hasIpv4 = Collections.list(nif.getInetAddresses()).stream()
                            .anyMatch(Inet4Address.class::isInstance);
                    if (hasIpv4) {
                        ch.join(group, nif);
                        joinedAny = true;
                    }
                } catch (IOException ignored) {
                }
            }
        } catch (IOException ignored) {
        }
        return joinedAny;
    }

    record DnsQuestion(String qname, int qtype, int qclass) {}

    private record ResourceRecord(String name, int type, int rrClass, int ttl, byte[] rdata) {}

    /**
     * Parses an incoming RFC 1035 / RFC 6762 DNS query packet and returns the matching mDNS
     * response wire bytes, or {@code null} if the packet is not a query or matches none of our
     * Time Machine / SMB / host records.
     */
    static byte[] handleDnsQueryPacket(
            byte[] packet,
            TimeMachineBonjourDescriptor descriptor,
            String ipv4Address,
            int ttlSeconds) {
        if (packet == null || packet.length < 12 || descriptor == null) {
            return null;
        }
        ByteBuffer buf = ByteBuffer.wrap(packet);
        int txId = buf.getShort(0) & 0xffff;
        int flags = buf.getShort(2) & 0xffff;
        if ((flags & 0x8000) != 0) {
            return null; // Ignore responses (QR == 1)
        }
        int qdCount = buf.getShort(4) & 0xffff;
        if (qdCount == 0) {
            return null;
        }

        int offset = 12;
        List<DnsQuestion> questions = new ArrayList<>(Math.min(qdCount, 16));
        for (int i = 0; i < qdCount && i < 16; i++) {
            NameDecodeResult decoded = decodeDomainName(packet, offset);
            if (decoded == null || decoded.nextOffset() + 4 > packet.length) {
                break;
            }
            int qtype = ByteBuffer.wrap(packet, decoded.nextOffset(), 2).getShort() & 0xffff;
            int qclass = ByteBuffer.wrap(packet, decoded.nextOffset() + 2, 2).getShort() & 0xffff;
            offset = decoded.nextOffset() + 4;
            questions.add(new DnsQuestion(normalizeFqdn(decoded.name()), qtype, qclass & 0x7fff));
        }

        if (questions.isEmpty()) {
            return null;
        }

        String instanceLabel = sanitizeDnsLabel(descriptor.serviceInstanceName());
        String hostFqdn = instanceLabel.toLowerCase(Locale.ROOT) + ".local.";
        String adiskInstance = instanceLabel + "." + TimeMachineBonjourDescriptor.ADISK_SERVICE_TYPE;
        String smbInstance = instanceLabel + "." + TimeMachineBonjourDescriptor.SMB_SERVICE_TYPE;
        String devInfoInstance = instanceLabel + "." + TimeMachineBonjourDescriptor.DEVICE_INFO_SERVICE_TYPE;

        byte[] ipv4Bytes = parseIpv4Bytes(ipv4Address);
        byte[] adiskTxtRdata = encodeTxtRdata(descriptor.adiskTxtRecords());
        byte[] devInfoTxtRdata = encodeTxtRdata(descriptor.deviceInfoTxtRecords());
        byte[] emptyTxtRdata = new byte[]{0};
        byte[] srvRdata = encodeSrvRdata(0, 0, descriptor.smbPort(), hostFqdn);

        List<ResourceRecord> answers = new ArrayList<>();
        List<ResourceRecord> additionals = new ArrayList<>();

        for (DnsQuestion q : questions) {
            if (q.qclass() != CLASS_IN && q.qclass() != TYPE_ANY) {
                continue;
            }
            String qn = q.qname().toLowerCase(Locale.ROOT);
            int qt = q.qtype();

            if (qn.equals(DNS_SD_SERVICES_QUERY) && (qt == TYPE_PTR || qt == TYPE_ANY)) {
                answers.add(new ResourceRecord(DNS_SD_SERVICES_QUERY, TYPE_PTR, CLASS_IN, ttlSeconds,
                        encodeDomainName(TimeMachineBonjourDescriptor.ADISK_SERVICE_TYPE)));
                answers.add(new ResourceRecord(DNS_SD_SERVICES_QUERY, TYPE_PTR, CLASS_IN, ttlSeconds,
                        encodeDomainName(TimeMachineBonjourDescriptor.SMB_SERVICE_TYPE)));
                answers.add(new ResourceRecord(DNS_SD_SERVICES_QUERY, TYPE_PTR, CLASS_IN, ttlSeconds,
                        encodeDomainName(TimeMachineBonjourDescriptor.DEVICE_INFO_SERVICE_TYPE)));
            } else if (qn.equals(TimeMachineBonjourDescriptor.ADISK_SERVICE_TYPE) && (qt == TYPE_PTR || qt == TYPE_ANY)) {
                answers.add(new ResourceRecord(TimeMachineBonjourDescriptor.ADISK_SERVICE_TYPE, TYPE_PTR, CLASS_IN,
                        ttlSeconds, encodeDomainName(adiskInstance)));
                additionals.add(new ResourceRecord(adiskInstance, TYPE_SRV, CLASS_IN_CACHE_FLUSH, ttlSeconds, srvRdata));
                additionals.add(new ResourceRecord(adiskInstance, TYPE_TXT, CLASS_IN_CACHE_FLUSH, ttlSeconds, adiskTxtRdata));
                additionals.add(new ResourceRecord(hostFqdn, TYPE_A, CLASS_IN_CACHE_FLUSH, ttlSeconds, ipv4Bytes));
            } else if (qn.equals(TimeMachineBonjourDescriptor.SMB_SERVICE_TYPE) && (qt == TYPE_PTR || qt == TYPE_ANY)) {
                answers.add(new ResourceRecord(TimeMachineBonjourDescriptor.SMB_SERVICE_TYPE, TYPE_PTR, CLASS_IN,
                        ttlSeconds, encodeDomainName(smbInstance)));
                additionals.add(new ResourceRecord(smbInstance, TYPE_SRV, CLASS_IN_CACHE_FLUSH, ttlSeconds, srvRdata));
                additionals.add(new ResourceRecord(smbInstance, TYPE_TXT, CLASS_IN_CACHE_FLUSH, ttlSeconds, emptyTxtRdata));
                additionals.add(new ResourceRecord(hostFqdn, TYPE_A, CLASS_IN_CACHE_FLUSH, ttlSeconds, ipv4Bytes));
            } else if (qn.equals(TimeMachineBonjourDescriptor.DEVICE_INFO_SERVICE_TYPE) && (qt == TYPE_PTR || qt == TYPE_ANY)) {
                answers.add(new ResourceRecord(TimeMachineBonjourDescriptor.DEVICE_INFO_SERVICE_TYPE, TYPE_PTR, CLASS_IN,
                        ttlSeconds, encodeDomainName(devInfoInstance)));
                additionals.add(new ResourceRecord(devInfoInstance, TYPE_TXT, CLASS_IN_CACHE_FLUSH, ttlSeconds, devInfoTxtRdata));
            } else if (qn.equals(adiskInstance.toLowerCase(Locale.ROOT))) {
                if (qt == TYPE_SRV || qt == TYPE_ANY) {
                    answers.add(new ResourceRecord(adiskInstance, TYPE_SRV, CLASS_IN_CACHE_FLUSH, ttlSeconds, srvRdata));
                    additionals.add(new ResourceRecord(hostFqdn, TYPE_A, CLASS_IN_CACHE_FLUSH, ttlSeconds, ipv4Bytes));
                }
                if (qt == TYPE_TXT || qt == TYPE_ANY) {
                    answers.add(new ResourceRecord(adiskInstance, TYPE_TXT, CLASS_IN_CACHE_FLUSH, ttlSeconds, adiskTxtRdata));
                }
            } else if (qn.equals(smbInstance.toLowerCase(Locale.ROOT))) {
                if (qt == TYPE_SRV || qt == TYPE_ANY) {
                    answers.add(new ResourceRecord(smbInstance, TYPE_SRV, CLASS_IN_CACHE_FLUSH, ttlSeconds, srvRdata));
                    additionals.add(new ResourceRecord(hostFqdn, TYPE_A, CLASS_IN_CACHE_FLUSH, ttlSeconds, ipv4Bytes));
                }
                if (qt == TYPE_TXT || qt == TYPE_ANY) {
                    answers.add(new ResourceRecord(smbInstance, TYPE_TXT, CLASS_IN_CACHE_FLUSH, ttlSeconds, emptyTxtRdata));
                }
            } else if (qn.equals(devInfoInstance.toLowerCase(Locale.ROOT))) {
                if (qt == TYPE_TXT || qt == TYPE_ANY) {
                    answers.add(new ResourceRecord(devInfoInstance, TYPE_TXT, CLASS_IN_CACHE_FLUSH, ttlSeconds, devInfoTxtRdata));
                }
            } else if (qn.equals(hostFqdn)) {
                if (qt == TYPE_A || qt == TYPE_ANY) {
                    answers.add(new ResourceRecord(hostFqdn, TYPE_A, CLASS_IN_CACHE_FLUSH, ttlSeconds, ipv4Bytes));
                }
            }
        }

        if (answers.isEmpty()) {
            return null;
        }
        return encodeDnsResponse(txId, answers, additionals);
    }

    static byte[] encodeFullServiceAnnouncement(
            int txId,
            TimeMachineBonjourDescriptor descriptor,
            String ipv4Address,
            int ttlSeconds) {
        String instanceLabel = sanitizeDnsLabel(descriptor.serviceInstanceName());
        String hostFqdn = instanceLabel.toLowerCase(Locale.ROOT) + ".local.";
        String adiskInstance = instanceLabel + "." + TimeMachineBonjourDescriptor.ADISK_SERVICE_TYPE;
        String smbInstance = instanceLabel + "." + TimeMachineBonjourDescriptor.SMB_SERVICE_TYPE;
        String devInfoInstance = instanceLabel + "." + TimeMachineBonjourDescriptor.DEVICE_INFO_SERVICE_TYPE;

        byte[] ipv4Bytes = parseIpv4Bytes(ipv4Address);
        byte[] adiskTxtRdata = encodeTxtRdata(descriptor.adiskTxtRecords());
        byte[] devInfoTxtRdata = encodeTxtRdata(descriptor.deviceInfoTxtRecords());
        byte[] srvRdata = encodeSrvRdata(0, 0, descriptor.smbPort(), hostFqdn);

        List<ResourceRecord> answers = List.of(
                new ResourceRecord(TimeMachineBonjourDescriptor.ADISK_SERVICE_TYPE, TYPE_PTR, CLASS_IN,
                        ttlSeconds, encodeDomainName(adiskInstance)),
                new ResourceRecord(TimeMachineBonjourDescriptor.SMB_SERVICE_TYPE, TYPE_PTR, CLASS_IN,
                        ttlSeconds, encodeDomainName(smbInstance)),
                new ResourceRecord(TimeMachineBonjourDescriptor.DEVICE_INFO_SERVICE_TYPE, TYPE_PTR, CLASS_IN,
                        ttlSeconds, encodeDomainName(devInfoInstance)),
                new ResourceRecord(adiskInstance, TYPE_SRV, CLASS_IN_CACHE_FLUSH, ttlSeconds, srvRdata),
                new ResourceRecord(adiskInstance, TYPE_TXT, CLASS_IN_CACHE_FLUSH, ttlSeconds, adiskTxtRdata),
                new ResourceRecord(smbInstance, TYPE_SRV, CLASS_IN_CACHE_FLUSH, ttlSeconds, srvRdata),
                new ResourceRecord(devInfoInstance, TYPE_TXT, CLASS_IN_CACHE_FLUSH, ttlSeconds, devInfoTxtRdata),
                new ResourceRecord(hostFqdn, TYPE_A, CLASS_IN_CACHE_FLUSH, ttlSeconds, ipv4Bytes));
        return encodeDnsResponse(txId, answers, List.of());
    }

    static byte[] buildDnsQueryPacket(int txId, String qname, int qtype) {
        ByteArrayOutputStream out = new ByteArrayOutputStream(128);
        ByteBuffer hdr = ByteBuffer.allocate(12);
        hdr.putShort((short) txId);
        hdr.putShort((short) 0x0000); // Standard query
        hdr.putShort((short) 1);      // QDCOUNT = 1
        hdr.putShort((short) 0);
        hdr.putShort((short) 0);
        hdr.putShort((short) 0);
        out.writeBytes(hdr.array());
        out.writeBytes(encodeDomainName(qname));
        ByteBuffer tail = ByteBuffer.allocate(4);
        tail.putShort((short) qtype);
        tail.putShort((short) CLASS_IN);
        out.writeBytes(tail.array());
        return out.toByteArray();
    }

    private static byte[] encodeDnsResponse(
            int txId,
            List<ResourceRecord> answers,
            List<ResourceRecord> additionals) {
        ByteArrayOutputStream out = new ByteArrayOutputStream(512);
        ByteBuffer hdr = ByteBuffer.allocate(12);
        hdr.putShort((short) txId);
        hdr.putShort((short) 0x8400); // QR=1 (Response), AA=1 (Authoritative)
        hdr.putShort((short) 0);      // QDCOUNT = 0 per RFC 6762 §6
        hdr.putShort((short) answers.size());
        hdr.putShort((short) 0);      // NSCOUNT = 0
        hdr.putShort((short) additionals.size());
        out.writeBytes(hdr.array());

        for (ResourceRecord rr : answers) {
            writeResourceRecord(out, rr);
        }
        for (ResourceRecord rr : additionals) {
            writeResourceRecord(out, rr);
        }
        return out.toByteArray();
    }

    private static void writeResourceRecord(ByteArrayOutputStream out, ResourceRecord rr) {
        out.writeBytes(encodeDomainName(rr.name()));
        ByteBuffer meta = ByteBuffer.allocate(10);
        meta.putShort((short) rr.type());
        meta.putShort((short) rr.rrClass());
        meta.putInt(rr.ttl());
        meta.putShort((short) rr.rdata().length);
        out.writeBytes(meta.array());
        out.writeBytes(rr.rdata());
    }

    static byte[] encodeDomainName(String fqdn) {
        String clean = normalizeFqdn(fqdn);
        if (clean.endsWith(".")) {
            clean = clean.substring(0, clean.length() - 1);
        }
        ByteArrayOutputStream out = new ByteArrayOutputStream(clean.length() + 2);
        if (!clean.isEmpty()) {
            for (String label : clean.split("\\.")) {
                if (label.isEmpty()) {
                    continue;
                }
                byte[] utf8 = label.getBytes(StandardCharsets.UTF_8);
                int len = Math.min(63, utf8.length);
                out.write(len);
                out.write(utf8, 0, len);
            }
        }
        out.write(0);
        return out.toByteArray();
    }

    private static byte[] encodeSrvRdata(int priority, int weight, int port, String targetFqdn) {
        byte[] target = encodeDomainName(targetFqdn);
        ByteBuffer b = ByteBuffer.allocate(6 + target.length);
        b.putShort((short) priority);
        b.putShort((short) weight);
        b.putShort((short) port);
        b.put(target);
        return b.array();
    }

    private static byte[] encodeTxtRdata(Map<String, String> entries) {
        if (entries == null || entries.isEmpty()) {
            return new byte[]{0};
        }
        ByteArrayOutputStream out = new ByteArrayOutputStream(256);
        for (Map.Entry<String, String> e : entries.entrySet()) {
            String pair = e.getKey() + "=" + e.getValue();
            byte[] utf8 = pair.getBytes(StandardCharsets.UTF_8);
            int len = Math.min(255, utf8.length);
            out.write(len);
            out.write(utf8, 0, len);
        }
        return out.size() == 0 ? new byte[]{0} : out.toByteArray();
    }

    private static byte[] parseIpv4Bytes(String ipv4) {
        try {
            InetAddress addr = InetAddress.getByName(ipv4);
            byte[] raw = addr.getAddress();
            if (raw.length == 4) {
                return raw;
            }
        } catch (IOException ignored) {
        }
        return new byte[]{127, 0, 0, 1};
    }

    private static String sanitizeDnsLabel(String raw) {
        if (raw == null || raw.isBlank()) {
            return "MagratheaTimeMachine";
        }
        return raw.trim().replace('.', '-');
    }

    private static String normalizeFqdn(String name) {
        if (name == null || name.isBlank()) {
            return ".";
        }
        String trimmed = name.trim();
        return trimmed.endsWith(".") ? trimmed : trimmed + ".";
    }

    record NameDecodeResult(String name, int nextOffset) {}

    static NameDecodeResult decodeDomainName(byte[] packet, int startOffset) {
        StringBuilder sb = new StringBuilder();
        int pos = startOffset;
        int nextAfterFirstJump = -1;
        int jumps = 0;
        while (pos >= 0 && pos < packet.length && jumps < 16) {
            int len = packet[pos] & 0xff;
            if (len == 0) {
                pos++;
                break;
            }
            if ((len & 0xC0) == 0xC0) {
                if (pos + 1 >= packet.length) {
                    return null;
                }
                int ptr = ((len & 0x3F) << 8) | (packet[pos + 1] & 0xff);
                if (nextAfterFirstJump < 0) {
                    nextAfterFirstJump = pos + 2;
                }
                pos = ptr;
                jumps++;
                continue;
            }
            if ((len & 0xC0) != 0 || pos + 1 + len > packet.length) {
                return null;
            }
            if (sb.length() > 0) {
                sb.append('.');
            }
            sb.append(new String(packet, pos + 1, len, StandardCharsets.UTF_8));
            pos += 1 + len;
        }
        int finalNext = nextAfterFirstJump >= 0 ? nextAfterFirstJump : pos;
        return new NameDecodeResult(sb.toString(), finalNext);
    }
}
