package com.hilabs.producer.service;

import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

import java.io.BufferedInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;

/**
 * Streaming MD5 — never holds the whole payload in memory. NPPES monthly is ~1.5 GB,
 * Open Payments yearly is ~3 GB, so a {@code Files.readAllBytes} approach is not OK.
 */
@Slf4j
@Service
public class ChecksumService {

    private static final int BUFFER_BYTES = 1 << 16; // 64 KiB

    public String md5Hex(Path file) {
        try {
            MessageDigest md = MessageDigest.getInstance("MD5");
            try (InputStream in = new BufferedInputStream(Files.newInputStream(file), BUFFER_BYTES)) {
                byte[] buf = new byte[BUFFER_BYTES];
                int read;
                while ((read = in.read(buf)) != -1) {
                    md.update(buf, 0, read);
                }
            }
            String hex = HexFormat.of().formatHex(md.digest());
            log.debug("md5(file={}) = {}", file, hex);
            return hex;
        } catch (NoSuchAlgorithmException nsae) {
            throw new IllegalStateException("MD5 algorithm missing from JRE", nsae);
        } catch (IOException ioe) {
            throw new RuntimeException("Failed to compute MD5 for " + file, ioe);
        }
    }
}
