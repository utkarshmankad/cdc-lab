package com.cdclab.observability;

import java.util.List;
import java.util.regex.Pattern;

/** Shared redaction boundary for logs, diagnostics, and later DLQ metadata. */
public final class LogSanitizer {
  public static final String REDACTED = "[REDACTED]";
  public static final int MAX_TEXT_LENGTH = 8192;
  private static final List<Pattern> SECRETS =
      List.of(
          Pattern.compile(
              "(?i)\\bauthorization[\\\"']?\\s*[:=]\\s*[\\\"']?(?:(?:bearer|basic|webhooksecret)\\s+)?[^\\s\\\"',;]+"),
          Pattern.compile("(?i)\\bbearer\\s+[^\\s\\\"',;]+"),
          Pattern.compile("\\beyJ[A-Za-z0-9_-]++\\.[A-Za-z0-9_-]++\\.[A-Za-z0-9_-]*+"),
          Pattern.compile("(?i)jdbc:[^\\s\\\"']++"));
  private static final Pattern CREDENTIAL =
      Pattern.compile(
          "(?i)(?<![a-z0-9_.-])([\\\"']?[a-z0-9_.-]*?(?:password|passwd|secret|token|api[_-]?key|dbpass|pwd)[a-z0-9_.-]*[\\\"']?\\s*[:=]\\s*)(?:\\\"(?:\\\\.|[^\\\"\\\\])*+(?:\\\"|$)|'(?:\\\\.|[^'\\\\])*+(?:'|$)|[^\\s,;&}]+)");
  private static final Pattern EMAIL =
      Pattern.compile("(?<![A-Za-z0-9._%+-])[A-Za-z0-9._%+-]++@[A-Za-z0-9.-]++");
  private static final Pattern PHONE_OR_CARD =
      Pattern.compile("(?<![\\w-])(?:\\+\\d[\\d ()-]{8,}\\d|\\d{13,19})(?![\\w-])");

  private LogSanitizer() {}

  public static String sanitize(String input) {
    if (input == null) {
      return "";
    }
    // Bound work even for hostile diagnostic inputs; sanitize the retained prefix before emission.
    String result = input.substring(0, Math.min(input.length(), MAX_TEXT_LENGTH * 2));
    // Keep each structured event on one line and prevent terminal-control injection.
    result = result.replaceAll("[\\p{Cntrl}&&[^\\n\\t]]", "").replace('\n', ' ').replace('\t', ' ');
    for (Pattern pattern : SECRETS) {
      result = pattern.matcher(result).replaceAll(REDACTED);
    }
    result = CREDENTIAL.matcher(result).replaceAll("$1" + REDACTED);
    result = EMAIL.matcher(result).replaceAll(REDACTED);
    result = PHONE_OR_CARD.matcher(result).replaceAll(REDACTED);
    if (result.length() > MAX_TEXT_LENGTH) {
      return result.substring(0, MAX_TEXT_LENGTH - 14) + "...[truncated]";
    }
    return result;
  }
}
