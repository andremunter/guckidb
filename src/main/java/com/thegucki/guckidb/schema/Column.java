package com.thegucki.guckidb.schema;

import java.util.Objects;

public record Column(String name, DataType type) {
    public Column {
        Objects.requireNonNull(type, "Type cannot be null");
        if (name == null || name.isBlank()) {
            throw new IllegalArgumentException("Column name cannot be blank");
        }
    }
}
