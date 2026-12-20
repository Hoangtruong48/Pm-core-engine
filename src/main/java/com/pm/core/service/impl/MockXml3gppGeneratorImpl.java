package com.pm.core.service.impl;

import com.pm.core.service.MockXml3gppGenerator;
import org.springframework.stereotype.Service;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.format.DateTimeFormatter;
import java.time.temporal.ChronoUnit;
import java.util.concurrent.ThreadLocalRandom;
import java.util.zip.GZIPOutputStream;

@Service
public class MockXml3gppGeneratorImpl implements MockXml3gppGenerator {

    @Override
    public byte[] generate(String stationId, int fileIndex, int recordsPerFile, boolean gzip, Instant ropEndTimeUtc)
            throws IOException {
        Instant normalizedEnd = ropEndTimeUtc.truncatedTo(ChronoUnit.MINUTES);
        Instant beginTime = normalizedEnd.minus(5, ChronoUnit.MINUTES);
        String beginIso = DateTimeFormatter.ISO_INSTANT.format(beginTime);
        String endIso = DateTimeFormatter.ISO_INSTANT.format(normalizedEnd);

        int safeRecords = Math.max(0, recordsPerFile);
        int group1Count = safeRecords / 2;
        int group2Count = safeRecords - group1Count;

        StringBuilder sb = new StringBuilder(Math.max(512, safeRecords * 165));
        sb.append("<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n");
        sb.append("<measCollecFile xmlns=\"http://www.3gpp.org/ftp/specs/archive/32_series/32.435#measCollec\">\n");
        sb.append("  <fileHeader fileFormatVersion=\"32.435 V15.0\">\n");
        sb.append("    <fileSender elementType=\"gNodeB\"/>\n");
        sb.append("    <measCollec beginTime=\"").append(beginIso).append("\"/>\n");
        sb.append("  </fileHeader>\n");
        sb.append("  <measData>\n");
        sb.append("    <managedElement localDn=\"Station=").append(stationId).append("\"/>\n");

        if (group1Count > 0) {
            appendMeasInfo(sb, 1, endIso, fileIndex * 1000 + 1, group1Count);
        }
        if (group2Count > 0) {
            appendMeasInfo(sb, 2, endIso, fileIndex * 1000 + 501, group2Count);
        }

        sb.append("  </measData>\n");
        sb.append("</measCollecFile>\n");

        byte[] xmlBytes = sb.toString().getBytes(StandardCharsets.UTF_8);
        if (!gzip) {
            return xmlBytes;
        }
        ByteArrayOutputStream baos = new ByteArrayOutputStream(xmlBytes.length / 4 + 128);
        try (GZIPOutputStream gzos = new GZIPOutputStream(baos)) {
            gzos.write(xmlBytes);
        }
        return baos.toByteArray();
    }

    private void appendMeasInfo(StringBuilder sb, int measInfoId, String endTimeIso, int baseCellId, int count) {
        ThreadLocalRandom rnd = ThreadLocalRandom.current();
        sb.append("    <measInfo measInfoId=\"").append(measInfoId).append("\">\n");
        sb.append("      <granPeriod duration=\"PT300S\" endTime=\"").append(endTimeIso).append("\"/>\n");
        sb.append("      <measType p=\"1\">c1</measType>\n");
        sb.append("      <measType p=\"2\">c2</measType>\n");
        sb.append("      <measType p=\"3\">c3</measType>\n");
        sb.append("      <measType p=\"4\">c4</measType>\n");
        sb.append("      <measType p=\"5\">c5</measType>\n");

        for (int i = 0; i < count; i++) {
            int cellId = baseCellId + i;
            sb.append("      <measValue measObjLdn=\"Cell=").append(cellId).append("\">\n");
            sb.append("        <r p=\"1\">").append(rnd.nextInt(1, 5000)).append("</r>\n");
            sb.append("        <r p=\"2\">").append(rnd.nextInt(1, 5000)).append("</r>\n");
            sb.append("        <r p=\"3\">").append(rnd.nextInt(1, 2000)).append("</r>\n");
            sb.append("        <r p=\"4\">").append(rnd.nextInt(1, 500)).append("</r>\n");
            if (i % 20 != 0) {
                sb.append("        <r p=\"5\">").append(rnd.nextInt(1, 500)).append("</r>\n");
            }
            sb.append("      </measValue>\n");
        }
        sb.append("    </measInfo>\n");
    }
}
