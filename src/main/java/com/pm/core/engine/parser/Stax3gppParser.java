package com.pm.core.engine.parser;

import com.ctc.wstx.stax.WstxInputFactory;
import com.pm.core.common.exception.PmParseException;
import com.pm.core.model.entity.KpiRecord;
import com.pm.core.model.entity.PmTask;
import org.springframework.stereotype.Component;

import javax.xml.stream.XMLInputFactory;
import javax.xml.stream.XMLStreamConstants;
import javax.xml.stream.XMLStreamReader;
import java.io.ByteArrayInputStream;
import java.io.InputStream;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.zip.GZIPInputStream;

@Component
public class Stax3gppParser {

    private static final Pattern CELL_ID_PATTERN = Pattern.compile("Cell=(\\d+)");

    private final XMLInputFactory xmlInputFactory;

    public Stax3gppParser() {
        WstxInputFactory factory = new WstxInputFactory();
        factory.setProperty(XMLInputFactory.SUPPORT_DTD, Boolean.FALSE);
        factory.setProperty(XMLInputFactory.IS_SUPPORTING_EXTERNAL_ENTITIES, Boolean.FALSE);
        factory.setProperty(XMLInputFactory.IS_COALESCING, Boolean.TRUE);
        factory.configureForSpeed();
        this.xmlInputFactory = factory;
    }

    public static boolean isGzip(byte[] bytes) {
        return bytes != null
                && bytes.length >= 2
                && bytes[0] == (byte) 0x1F
                && bytes[1] == (byte) 0x8B;
    }

    public List<KpiRecord> parse(PmTask task, byte[] rawBytes) {
        if (rawBytes == null || rawBytes.length == 0) {
            return List.of();
        }

        List<KpiRecord> results = new ArrayList<>(1024);
        try (InputStream xmlStream = isGzip(rawBytes)
                ? new GZIPInputStream(new ByteArrayInputStream(rawBytes))
                : new ByteArrayInputStream(rawBytes)) {

            XMLStreamReader reader = xmlInputFactory.createXMLStreamReader(xmlStream, "UTF-8");
            try {
                parseStream(reader, task, results);
            } finally {
                closeReaderQuietly(reader);
            }
            return results;
        } catch (PmParseException ex) {
            throw ex;
        } catch (Exception ex) {
            throw new PmParseException(
                    "Failed to parse 3GPP XML for taskId=" + task.id() + ", path=" + task.remoteFilePath() + ": " + ex.getMessage(),
                    ex
            );
        }
    }

    private static void closeReaderQuietly(XMLStreamReader reader) {
        if (reader != null) {
            try {
                reader.close();
            } catch (Exception ignored) {
                // avoid masking primary parse exception
            }
        }
    }

    private void parseStream(XMLStreamReader reader, PmTask task, List<KpiRecord> results) throws Exception {
        int currentCounterGroupId = -1;
        long currentRopTime = task.ropTime();
        Map<Integer, Integer> positionToSlot = new HashMap<>(8);

        boolean inMeasValue = false;
        int currentCellId = -1;
        int c1 = -1;
        int c2 = -1;
        int c3 = -1;
        short c4 = -1;
        short c5 = -1;

        while (reader.hasNext()) {
            int event = reader.next();
            if (event == XMLStreamConstants.START_ELEMENT) {
                String localName = reader.getLocalName();
                switch (localName) {
                    case "measInfo" -> {
                        String measInfoIdAttr = reader.getAttributeValue(null, "measInfoId");
                        if (measInfoIdAttr == null || measInfoIdAttr.isBlank()) {
                            throw new PmParseException("Missing measInfoId attribute on <measInfo>");
                        }
                        currentCounterGroupId = Integer.parseInt(measInfoIdAttr.trim());
                        currentRopTime = task.ropTime();
                        positionToSlot.clear();
                    }
                    case "granPeriod" -> {
                        String endTime = reader.getAttributeValue(null, "endTime");
                        if (endTime != null && !endTime.isBlank()) {
                            currentRopTime = OffsetDateTime.parse(endTime.trim()).toEpochSecond();
                        }
                    }
                    case "measType" -> {
                        String posAttr = reader.getAttributeValue(null, "p");
                        String counterName = reader.getElementText().trim();
                        if (posAttr != null && !posAttr.isBlank()) {
                            int pos = Integer.parseInt(posAttr.trim());
                            int slot = mapCounterSlot(counterName);
                            if (slot > 0) {
                                positionToSlot.put(pos, slot);
                            }
                        }
                    }
                    case "measValue" -> {
                        String ldn = reader.getAttributeValue(null, "measObjLdn");
                        currentCellId = extractCellId(ldn);
                        c1 = -1;
                        c2 = -1;
                        c3 = -1;
                        c4 = -1;
                        c5 = -1;
                        inMeasValue = true;
                    }
                    case "r" -> {
                        if (inMeasValue) {
                            String posAttr = reader.getAttributeValue(null, "p");
                            String rawVal = reader.getElementText().trim();
                            if (posAttr != null && !posAttr.isBlank()
                                    && !rawVal.isEmpty()
                                    && !"NIL".equalsIgnoreCase(rawVal)) {
                                Integer slot = positionToSlot.get(Integer.parseInt(posAttr.trim()));
                                if (slot != null) {
                                    switch (slot) {
                                        case 1 -> c1 = Integer.parseInt(rawVal);
                                        case 2 -> c2 = Integer.parseInt(rawVal);
                                        case 3 -> c3 = Integer.parseInt(rawVal);
                                        case 4 -> c4 = Short.parseShort(rawVal);
                                        case 5 -> c5 = Short.parseShort(rawVal);
                                        default -> {
                                            // ignore unknown slot
                                        }
                                    }
                                }
                            }
                        }
                    }
                    default -> {
                        // ignore other tags
                    }
                }
            } else if (event == XMLStreamConstants.END_ELEMENT) {
                String localName = reader.getLocalName();
                if ("measValue".equals(localName) && inMeasValue) {
                    if (currentCounterGroupId <= 0) {
                        throw new PmParseException("Encountered <measValue> outside valid <measInfo>");
                    }
                    results.add(new KpiRecord(
                            task.id(),
                            task.stationId(),
                            currentCounterGroupId,
                            currentCellId,
                            currentRopTime,
                            c1, c2, c3, c4, c5
                    ));
                    inMeasValue = false;
                }
            }
        }
    }

    private static int mapCounterSlot(String counterName) {
        return switch (counterName) {
            case "c1" -> 1;
            case "c2" -> 2;
            case "c3" -> 3;
            case "c4" -> 4;
            case "c5" -> 5;
            default -> -1;
        };
    }

    private static int extractCellId(String measObjLdn) {
        if (measObjLdn == null || measObjLdn.isBlank()) {
            throw new PmParseException("Missing measObjLdn attribute on <measValue>");
        }
        Matcher matcher = CELL_ID_PATTERN.matcher(measObjLdn);
        if (!matcher.find()) {
            throw new PmParseException("Unable to extract Cell=<id> from measObjLdn: " + measObjLdn);
        }
        return Integer.parseInt(matcher.group(1));
    }
}
