package com.example.magrathea.timemachine;

import static org.junit.jupiter.api.Assertions.*;

import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetAddress;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

class TimeMachineMdnsResponderTest {

    @Test
    void liveUdpMdnsResponderAnswersDnsSdAdiskSmbDeviceInfoAndHostQueries() throws Exception {
        TimeMachineBonjourDescriptor descriptor = TimeMachineBonjourDescriptor.forBuckets(
                "MagratheaTM",
                10445,
                "MacSamba",
                List.of("tm-backups", "imac-archive"));

        try (TimeMachineMdnsResponder responder =
                new TimeMachineMdnsResponder("127.0.0.1", 0, "127.0.0.1", () -> descriptor)) {
            responder.start();
            assertTrue(responder.isRunning());
            int mdnsPort = responder.listeningPort();
            assertTrue(mdnsPort > 0);

            try (DatagramSocket client = new DatagramSocket()) {
                client.setSoTimeout(3_000);
                InetAddress loopback = InetAddress.getByName("127.0.0.1");

                // 1. DNS-SD service enumeration (_services._dns-sd._udp.local. PTR)
                byte[] sdResp = sendQuery(client, loopback, mdnsPort, 0x101,
                        TimeMachineMdnsResponder.DNS_SD_SERVICES_QUERY, TimeMachineMdnsResponder.TYPE_PTR);
                ParsedDns parsedSd = parseDnsPacket(sdResp);
                assertEquals(0x101, parsedSd.txId());
                assertEquals(0x8400, parsedSd.flags() & 0x8400, "Must be authoritative DNS response (QR=1, AA=1)");
                assertEquals(3, parsedSd.anCount());
                assertTrue(parsedSd.rawAscii().contains("_adisk._tcp.local"));
                assertTrue(parsedSd.rawAscii().contains("_smb._tcp.local"));
                assertTrue(parsedSd.rawAscii().contains("_device-info._tcp.local"));

                // 2. Apple Time Machine _adisk._tcp.local. PTR query -> PTR answer + SRV, TXT (adVF=0x82), A additionals
                byte[] adiskResp = sendQuery(client, loopback, mdnsPort, 0x202,
                        TimeMachineBonjourDescriptor.ADISK_SERVICE_TYPE, TimeMachineMdnsResponder.TYPE_PTR);
                ParsedDns parsedAdisk = parseDnsPacket(adiskResp);
                assertEquals(1, parsedAdisk.anCount());
                assertEquals(3, parsedAdisk.arCount());
                assertEquals(10445, parsedAdisk.firstSrvPort(), "SRV record must advertise exact Time Machine SMB port");
                assertTrue(parsedAdisk.txtEntries().contains("sys=waMa=0,adVF=0x100"));
                assertTrue(parsedAdisk.txtEntries().stream()
                        .anyMatch(s -> s.startsWith("dk0=adVN=tm-backups,adVF=0x82,adVU=")));
                assertTrue(parsedAdisk.txtEntries().stream()
                        .anyMatch(s -> s.startsWith("dk1=adVN=imac-archive,adVF=0x82,adVU=")));
                assertArrayEquals(new byte[]{127, 0, 0, 1}, parsedAdisk.firstIpv4());

                // 3. _smb._tcp.local. PTR query -> SRV port 10445
                byte[] smbResp = sendQuery(client, loopback, mdnsPort, 0x303,
                        TimeMachineBonjourDescriptor.SMB_SERVICE_TYPE, TimeMachineMdnsResponder.TYPE_PTR);
                ParsedDns parsedSmb = parseDnsPacket(smbResp);
                assertEquals(1, parsedSmb.anCount());
                assertEquals(10445, parsedSmb.firstSrvPort());

                // 4. _device-info._tcp.local. PTR query -> model=MacSamba
                byte[] devResp = sendQuery(client, loopback, mdnsPort, 0x404,
                        TimeMachineBonjourDescriptor.DEVICE_INFO_SERVICE_TYPE, TimeMachineMdnsResponder.TYPE_PTR);
                ParsedDns parsedDev = parseDnsPacket(devResp);
                assertTrue(parsedDev.txtEntries().contains("model=MacSamba"));

                // 5. Direct host A query (magratheatm.local.)
                byte[] hostResp = sendQuery(client, loopback, mdnsPort, 0x505,
                        "magratheatm.local.", TimeMachineMdnsResponder.TYPE_A);
                ParsedDns parsedHost = parseDnsPacket(hostResp);
                assertEquals(1, parsedHost.anCount());
                assertArrayEquals(new byte[]{127, 0, 0, 1}, parsedHost.firstIpv4());
            }

            responder.stop();
            assertFalse(responder.isRunning());
        }
    }

    private static byte[] sendQuery(
            DatagramSocket client, InetAddress host, int port, int txId, String qname, int qtype) throws Exception {
        byte[] req = TimeMachineMdnsResponder.buildDnsQueryPacket(txId, qname, qtype);
        client.send(new DatagramPacket(req, req.length, host, port));
        byte[] buf = new byte[2048];
        DatagramPacket reply = new DatagramPacket(buf, buf.length);
        client.receive(reply);
        byte[] exact = new byte[reply.getLength()];
        System.arraycopy(reply.getData(), 0, exact, 0, reply.getLength());
        return exact;
    }

    private record ParsedDns(
            int txId,
            int flags,
            int anCount,
            int arCount,
            int firstSrvPort,
            byte[] firstIpv4,
            List<String> txtEntries,
            String rawAscii) {}

    private static ParsedDns parseDnsPacket(byte[] pkt) {
        ByteBuffer b = ByteBuffer.wrap(pkt);
        int txId = b.getShort(0) & 0xffff;
        int flags = b.getShort(2) & 0xffff;
        int qd = b.getShort(4) & 0xffff;
        int an = b.getShort(6) & 0xffff;
        int ns = b.getShort(8) & 0xffff;
        int ar = b.getShort(10) & 0xffff;

        int pos = 12;
        for (int i = 0; i < qd; i++) {
            var n = TimeMachineMdnsResponder.decodeDomainName(pkt, pos);
            assertNotNull(n);
            pos = n.nextOffset() + 4;
        }

        int srvPort = -1;
        byte[] ipv4 = null;
        List<String> txts = new ArrayList<>();
        StringBuilder names = new StringBuilder();
        int totalRrs = an + ns + ar;
        for (int i = 0; i < totalRrs && pos < pkt.length; i++) {
            var n = TimeMachineMdnsResponder.decodeDomainName(pkt, pos);
            assertNotNull(n);
            names.append(n.name()).append(' ');
            pos = n.nextOffset();
            int type = ByteBuffer.wrap(pkt, pos, 2).getShort() & 0xffff;
            int rdLen = ByteBuffer.wrap(pkt, pos + 8, 2).getShort() & 0xffff;
            int rdataOff = pos + 10;
            if (type == TimeMachineMdnsResponder.TYPE_PTR) {
                var target = TimeMachineMdnsResponder.decodeDomainName(pkt, rdataOff);
                if (target != null) {
                    names.append(target.name()).append(' ');
                }
            } else if (type == TimeMachineMdnsResponder.TYPE_SRV && rdLen >= 6) {
                srvPort = ByteBuffer.wrap(pkt, rdataOff + 4, 2).getShort() & 0xffff;
            } else if (type == TimeMachineMdnsResponder.TYPE_A && rdLen == 4) {
                ipv4 = new byte[]{pkt[rdataOff], pkt[rdataOff + 1], pkt[rdataOff + 2], pkt[rdataOff + 3]};
            } else if (type == TimeMachineMdnsResponder.TYPE_TXT) {
                int tp = rdataOff;
                int limit = rdataOff + rdLen;
                while (tp < limit) {
                    int slen = pkt[tp] & 0xff;
                    tp++;
                    if (slen > 0 && tp + slen <= limit) {
                        txts.add(new String(pkt, tp, slen, StandardCharsets.UTF_8));
                    }
                    tp += slen;
                }
            }
            pos = rdataOff + rdLen;
        }
        return new ParsedDns(txId, flags, an, ar, srvPort, ipv4, txts, names.toString());
    }
}
