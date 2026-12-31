package com.thegucki.guckidb.schema;

import java.util.Arrays;

public class Tuple {
    private final Object[] values;

    public Tuple(Object... values) {
        this.values = Arrays.copyOf(values, values.length);
    }

    public int size() { return values.length; }
    public Object getValue(int index) { return values[index]; }
    public boolean isNull(int index) { return values[index] == null; }
    public Integer getInt(int index) { return (Integer) values[index]; }
    public Long getLong(int index) { return (Long) values[index]; }
    public Boolean getBool(int index) { return (Boolean) values[index]; }
    public String getString(int index) { return (String) values[index]; }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (!(o instanceof Tuple other)) return false;
        return Arrays.equals(this.values, other.values);
    }

    @Override
    public int hashCode() { return Arrays.hashCode(values); }

    @Override
    public String toString() { return Arrays.toString(values); }
}
