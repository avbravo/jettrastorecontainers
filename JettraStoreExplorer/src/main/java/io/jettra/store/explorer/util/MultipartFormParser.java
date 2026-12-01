package io.jettra.store.explorer.util;

import io.jettra.server.core.http.HttpRequest;

import java.io.ByteArrayOutputStream;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Utilidad para decodificar cuerpos HTTP POST tanto en formato
 * {@code application/x-www-form-urlencoded} como {@code multipart/form-data},
 * preservando íntegros los bytes binarios de archivos subidos (.jbk, .snap, .sql, etc.).
 */
public final class MultipartFormParser {

    public record UploadedFile(String fieldName, String fileName, String contentType, byte[] bytes) {}

    public record ParsedForm(Map<String, String> fields, Map<String, UploadedFile> files) {}

    private MultipartFormParser() {}

    public static ParsedForm parse(HttpRequest req) {
        Map<String, String> fields = new LinkedHashMap<>();
        Map<String, UploadedFile> files = new LinkedHashMap<>();
        if (req == null) {
            return new ParsedForm(fields, files);
        }

        String contentType = findHeaderIgnoreCase(req.getHeaders(), "Content-Type");
        byte[] body = req.getBody();
        if (body == null) {
            body = new byte[0];
        }

        if (contentType != null && contentType.toLowerCase().contains("multipart/form-data")) {
            String boundary = extractBoundary(contentType);
            if (boundary != null && !boundary.isEmpty()) {
                parseMultipart(body, boundary, fields, files);
                return new ParsedForm(fields, files);
            }
        }

        String bodyStr = new String(body, StandardCharsets.UTF_8);
        parseUrlEncoded(bodyStr, fields);
        return new ParsedForm(fields, files);
    }

    public static void parseUrlEncoded(String body, Map<String, String> out) {
        if (body == null || body.isBlank()) {
            return;
        }
        for (String pair : body.split("&")) {
            int idx = pair.indexOf('=');
            if (idx > 0) {
                String k = URLDecoder.decode(pair.substring(0, idx), StandardCharsets.UTF_8);
                String v = URLDecoder.decode(pair.substring(idx + 1), StandardCharsets.UTF_8);
                out.put(k, v);
            }
        }
    }

    private static String findHeaderIgnoreCase(Map<String, String> headers, String target) {
        if (headers == null) return null;
        for (Map.Entry<String, String> e : headers.entrySet()) {
            if (e.getKey() != null && e.getKey().equalsIgnoreCase(target)) {
                return e.getValue();
            }
        }
        return null;
    }

    private static String extractBoundary(String contentType) {
        for (String part : contentType.split(";")) {
            String trimmed = part.trim();
            if (trimmed.toLowerCase().startsWith("boundary=")) {
                String val = trimmed.substring("boundary=".length()).trim();
                if (val.startsWith("\"") && val.endsWith("\"") && val.length() >= 2) {
                    val = val.substring(1, val.length() - 1);
                }
                return val;
            }
        }
        return null;
    }

    private static void parseMultipart(byte[] body, String boundary,
                                       Map<String, String> fields,
                                       Map<String, UploadedFile> files) {
        byte[] boundaryBytes = ("--" + boundary).getBytes(StandardCharsets.ISO_8859_1);
        byte[] headerSep = "\r\n\r\n".getBytes(StandardCharsets.ISO_8859_1);

        int pos = indexOf(body, boundaryBytes, 0);
        if (pos < 0) {
            return;
        }

        while (pos >= 0) {
            int partStart = pos + boundaryBytes.length;
            // End boundary "--"
            if (partStart + 1 < body.length && body[partStart] == '-' && body[partStart + 1] == '-') {
                break;
            }
            if (partStart + 1 < body.length && body[partStart] == '\r' && body[partStart + 1] == '\n') {
                partStart += 2;
            } else if (partStart < body.length && body[partStart] == '\n') {
                partStart += 1;
            }

            int nextBoundary = indexOf(body, boundaryBytes, partStart);
            if (nextBoundary < 0) {
                break;
            }

            int headerEnd = indexOf(body, headerSep, partStart);
            int contentOffset = 4;
            if (headerEnd < 0 || headerEnd >= nextBoundary) {
                byte[] lfSep = "\n\n".getBytes(StandardCharsets.ISO_8859_1);
                headerEnd = indexOf(body, lfSep, partStart);
                contentOffset = 2;
            }

            if (headerEnd >= partStart && headerEnd < nextBoundary) {
                String headersBlock = new String(body, partStart, headerEnd - partStart, StandardCharsets.UTF_8);
                int dataStart = headerEnd + contentOffset;
                int dataEnd = nextBoundary;
                if (dataEnd >= 2 && body[dataEnd - 2] == '\r' && body[dataEnd - 1] == '\n') {
                    dataEnd -= 2;
                } else if (dataEnd >= 1 && body[dataEnd - 1] == '\n') {
                    dataEnd -= 1;
                }

                String disposition = null;
                String partContentType = null;
                for (String headerLine : headersBlock.split("\\r?\\n")) {
                    int colon = headerLine.indexOf(':');
                    if (colon > 0) {
                        String hName = headerLine.substring(0, colon).trim();
                        String hVal = headerLine.substring(colon + 1).trim();
                        if ("Content-Disposition".equalsIgnoreCase(hName)) {
                            disposition = hVal;
                        } else if ("Content-Type".equalsIgnoreCase(hName)) {
                            partContentType = hVal;
                        }
                    }
                }

                if (disposition != null) {
                    String fieldName = extractParam(disposition, "name");
                    String fileName = extractParam(disposition, "filename");
                    byte[] partBytes = (dataEnd > dataStart)
                            ? Arrays.copyOfRange(body, dataStart, dataEnd)
                            : new byte[0];

                    if (fieldName != null) {
                        if (fileName != null) {
                            String cleanFileName = sanitizeFileName(fileName);
                            if (!cleanFileName.isEmpty() || partBytes.length > 0) {
                                files.put(fieldName, new UploadedFile(fieldName, cleanFileName, partContentType, partBytes));
                            }
                        } else {
                            fields.put(fieldName, new String(partBytes, StandardCharsets.UTF_8));
                        }
                    }
                }
            }

            pos = nextBoundary;
        }
    }

    private static String extractParam(String header, String paramName) {
        String[] segments = header.split(";");
        for (String seg : segments) {
            String t = seg.trim();
            String prefix = paramName + "=";
            if (t.toLowerCase().startsWith(prefix.toLowerCase())) {
                String val = t.substring(prefix.length()).trim();
                if (val.startsWith("\"") && val.endsWith("\"") && val.length() >= 2) {
                    val = val.substring(1, val.length() - 1);
                }
                return val;
            }
        }
        return null;
    }

    private static String sanitizeFileName(String raw) {
        if (raw == null) return "";
        String normalized = raw.replace('\\', '/');
        int lastSlash = normalized.lastIndexOf('/');
        return (lastSlash >= 0 ? normalized.substring(lastSlash + 1) : normalized).trim();
    }

    private static int indexOf(byte[] haystack, byte[] needle, int fromIndex) {
        if (needle.length == 0 || haystack.length < needle.length) return -1;
        outer:
        for (int i = Math.max(0, fromIndex); i <= haystack.length - needle.length; i++) {
            for (int j = 0; j < needle.length; j++) {
                if (haystack[i + j] != needle[j]) {
                    continue outer;
                }
            }
            return i;
        }
        return -1;
    }
}
