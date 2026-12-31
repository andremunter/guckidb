package com.thegucki.guckidb.schema;

import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

public class TupleSerializerTest {
    private final Schema userSchema = new Schema(List.of(
            new Column("id", DataType.INT),
            new Column("score", DataType.LONG),
            new Column("active", DataType.BOOL),
            new Column("name", DataType.STRING)
    ));

    @Test
    void roundTripsAllSupportedTypes() {
        Tuple original = new Tuple(42, 9_876_543_210L, true, "André åäöhöhö");
        byte[] encoded = TupleSerializer.serialize(original, userSchema);
        Tuple decoded = TupleSerializer.deserialize(encoded, userSchema);

        assertEquals(original, decoded);
        assertEquals(42, decoded.getInt(0));
        assertEquals(9_876_543_210L, decoded.getLong(1));
        assertTrue(decoded.getBool(2));
        assertEquals("André åäöhöhö", decoded.getString(3));
    }

    @Test
    void roundTripsNullsAndEmptyString() {
        Tuple original = new Tuple(1, null, false, "");
        byte[] encoded = TupleSerializer.serialize(original, userSchema);
        Tuple decoded = TupleSerializer.deserialize(encoded, userSchema);

        assertEquals(original, decoded);
        assertTrue(decoded.isNull(1));
        assertFalse(decoded.getBool(2));
        assertEquals("", decoded.getString(3));
    }

    @Test
    void rejectsWrongArityAndTypeMismatch() {
        assertThrows(IllegalArgumentException.class, () ->
                TupleSerializer.serialize(new Tuple(1, 2), userSchema)
        );
        assertThrows(IllegalArgumentException.class, () ->
                TupleSerializer.serialize(new Tuple("not-an-int", 2L, true, "ok"), userSchema)
        );
    }
}
