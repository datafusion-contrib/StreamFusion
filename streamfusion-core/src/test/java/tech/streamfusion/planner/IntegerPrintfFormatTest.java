package tech.streamfusion.planner;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import org.junit.jupiter.api.Test;

class IntegerPrintfFormatTest {
  @Test
  void exactIntegerFormatsRespectIndexingAndQualificationBounds() {
    for (String format : List.of("", "%%", "%d/%s/%1$x", "%+020d:%2$-12.3S:%1$08X",
        "%1$d/%<x/%s", "%b/%1$B/%.0b/%2$8.2B", "%-8.3b", "%256d", "%.256s", "%1$-12.4H/%<h",
        "%3%/%s/%1$#08X/%1$(020d/%-3%",
        "a".repeat(512))) {
      assertTrue(IntegerPrintfFormat.supports(format, 2), format);
    }
    assertTrue(IntegerPrintfFormat.supports("%%", 0));
    assertTrue(IntegerPrintfFormat.supports("%%n", 0));
    if (System.lineSeparator().equals("\n")) {
      assertTrue(IntegerPrintfFormat.supports("%n%1$d", 1));
    } else {
      assertFalse(IntegerPrintfFormat.supports("%n%1$d", 1));
    }
  }

  @Test
  void invalidFlagsTypesAndUnboundedFormatsRetainTheirPreviousRoute() {
    for (String format : List.of("%2n", "%f", "%c", "%+b", "%0b", "%#B", "%#d", "%257d", "%.257s",
        "%+s", "%--12d", "%0d", "%+ d", "%1$<s", "%<s", "%0$d", "%3$d",
        "%2147483648$d", "%2147483648d", "%", "a".repeat(513), "\u00e9%s")) {
      assertFalse(IntegerPrintfFormat.supports(format, 2), format);
    }
    assertFalse(IntegerPrintfFormat.supports("%d", 0));
  }

  @Test
  void booleanArgumentTypesAreValidatedAtTheirActualIndices() {
    boolean[] mixed = {true, false};
    for (String format : List.of("%s/%2$+08d/%1$B/%<s", "%2$b/%1$8.2S/%2$x", "%%", "%.0b")) {
      assertTrue(IntegerPrintfFormat.supports(format, mixed), format);
    }
    for (String format : List.of("%d", "%1$x", "%2$d/%<s/%d", "%0$b", "%+b", "%3$b")) {
      assertFalse(IntegerPrintfFormat.supports(format, mixed), format);
    }
    assertTrue(IntegerPrintfFormat.supports("%1$B/%2$s/%<b", new boolean[] {true, true}));
  }

  @Test
  void integerTextKeepsTheStringArgumentConversionContract() {
    boolean[] bool = {false, false};
    boolean[] text = {true, false};
    for (String format : List.of("%s/%d", "%1$12.3S/%1$b/%2$08x", "%2$s/%<d/%s",
        "%s:%h", "%2$H/%<h/%s", "%%/%2$h/%s/%h")) {
      assertTrue(IntegerPrintfFormat.supports(format, bool, text), format);
    }
    for (String format : List.of("%1$d", "%1$x", "%1$o", "%1$s/%<d", "%1$h", "%s/%<H",
        "%2$h/%h", "%0$s")) {
      assertFalse(IntegerPrintfFormat.supports(format, bool, text), format);
    }
    assertTrue(IntegerPrintfFormat.supports("%1$s/%2$b/%1$B",
        new boolean[] {false, true}, text));
    assertFalse(IntegerPrintfFormat.supports("%1$s/%2$d",
        new boolean[] {false, true}, text));
  }
}
