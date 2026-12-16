package org.example.e2etests.util;

import io.jsonwebtoken.Jwts;
import io.jsonwebtoken.security.Keys;

import javax.crypto.SecretKey;
import java.time.Duration;
import java.time.Instant;
import java.util.Base64;
import java.util.Date;
import java.util.List;

public final class JwtTestUtils {

    private JwtTestUtils() {}

    public static SecretKey secretKey(String jwtSecret) {
        return Keys.hmacShaKeyFor(Base64.getDecoder().decode(jwtSecret));
    }

    public static String getAdminJWT(String jwtSecret) {
        SecretKey key = secretKey(jwtSecret);
        Date now = new Date();
        return Jwts.builder()
                .subject("review_test")
                .claim("roles", List.of("ADMIN"))
                .claim("telegram_username", "e2e_test_admin")
                .issuedAt(now)
                .expiration(new Date(now.getTime() + 3_600_000))
                .signWith(key)
                .compact();
    }

    public static String createToken(String jwtSecret, long telegramUserId, String role, String telegramUsername) {
        Instant now = Instant.now();
        Date expiredAt = Date.from(now.plus(Duration.ofHours(1)));

        return Jwts.builder()
                .subject(Long.toString(telegramUserId))
                .claim("roles", List.of(role))
                .claim("telegram_username", telegramUsername)
                .issuedAt(Date.from(now))
                .expiration(expiredAt)
                .signWith(secretKey(jwtSecret))
                .compact();
    }
}