package io.github.xinfra.lab.adb.fe.mysql;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Arrays;
import java.util.concurrent.ConcurrentHashMap;

public class UserManager {

    private static final Logger LOG = LoggerFactory.getLogger(UserManager.class);

    private final ConcurrentHashMap<String, UserEntry> users = new ConcurrentHashMap<>();
    private final boolean authEnabled;

    public UserManager() {
        this(null);
    }

    public UserManager(String rootPassword) {
        if (rootPassword != null && !rootPassword.isEmpty()) {
            addUser("root", rootPassword);
            authEnabled = true;
            LOG.info("Authentication enabled with root user");
        } else {
            authEnabled = false;
            LOG.info("Authentication disabled (no root password set)");
        }
    }

    public void addUser(String username, String password) {
        byte[] hash = sha1(password.getBytes(StandardCharsets.UTF_8));
        users.put(username, new UserEntry(username, hash));
    }

    public void removeUser(String username) {
        users.remove(username);
    }

    public boolean authenticate(String username, byte[] authResponse, byte[] scramble) {
        if (!authEnabled) return true;

        UserEntry entry = users.get(username);
        if (entry == null) return false;
        if (authResponse == null || authResponse.length == 0) {
            return entry.passwordHash.length == 0;
        }

        // mysql_native_password: SHA1(password) XOR SHA1(scramble + SHA1(SHA1(password)))
        byte[] sha1Password = entry.passwordHash;
        byte[] doubleSha1 = sha1(sha1Password);
        byte[] scramblePlusDoubleSha1 = new byte[scramble.length + doubleSha1.length];
        System.arraycopy(scramble, 0, scramblePlusDoubleSha1, 0, scramble.length);
        System.arraycopy(doubleSha1, 0, scramblePlusDoubleSha1, scramble.length, doubleSha1.length);
        byte[] expected = sha1(scramblePlusDoubleSha1);

        for (int i = 0; i < expected.length; i++) {
            expected[i] ^= sha1Password[i];
        }

        return Arrays.equals(expected, authResponse);
    }

    public boolean isAuthEnabled() { return authEnabled; }

    static byte[] sha1(byte[] data) {
        try {
            return MessageDigest.getInstance("SHA-1").digest(data);
        } catch (NoSuchAlgorithmException e) {
            throw new RuntimeException("SHA-1 not available", e);
        }
    }

    private static class UserEntry {
        final String username;
        final byte[] passwordHash;

        UserEntry(String username, byte[] passwordHash) {
            this.username = username;
            this.passwordHash = passwordHash;
        }
    }
}
