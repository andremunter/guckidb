package com.thegucki.guckidb.cli;


import com.thegucki.guckidb.storage.DiskManager;
import com.thegucki.guckidb.storage.SlottedPage;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;

public class Main {

    public static void main(String[] args) {

        // Just a demo test with temporary Person class, with poor implementation :]

        Path dbPath = Path.of("database");
        Path dbFile = dbPath.resolve("database.db");

        Person p1 = new Person("Gucki", "0730330303", 83.5, 178.0);
        Person p2 = new Person("Katerina", "0104635000", 66, 165.0);

        try {

            Files.createDirectories(dbPath);

            try (DiskManager diskManager = new DiskManager(dbFile)) {
                SlottedPage page = new SlottedPage(0);
                page.insertString(String.format("%s, %s, %.1f, %.1f", p1.name(), p1.phoneNo(), p1.weightKg(), p1.heightCm()));
                page.insertString(String.format("%s, %s, %.1f, %.1f", p2.name(), p2.phoneNo(), p2.weightKg(), p2.heightCm()));

                diskManager.writePage(page.toRawPage());
            }
        } catch (IOException e) {
            IO.println("DiskManager error: " + e);
        }

    }

}
