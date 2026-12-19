package com.ebremer.beakgraph.store;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.channels.FileChannel;
import java.nio.file.AccessDeniedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.List;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledOnOs;
import org.junit.jupiter.api.condition.OS;
import org.junit.jupiter.api.io.TempDir;

/** Windows does not rename a directory while a file in it is open: a store's last step waits for it (BG-467). */
@EnabledOnOs(OS.WINDOWS)
class ZarrRenameTest {

    @TempDir
    Path dir;

    private List<Path> siblings() throws Exception {
        try (Stream<Path> s = Files.list(dir)) {
            return s.toList();
        }
    }

    /** A file in the store being written, opened as another program would. */
    private FileChannel hold() throws Exception {
        Path work = siblings().stream().filter(p -> p.toString().endsWith(".partial")).findFirst().orElseThrow();
        return FileChannel.open(Files.writeString(work.resolve("held"), "x"), StandardOpenOption.READ);
    }

    @Test
    void aFileHeldForAMomentDoesNotFailTheStore() throws Exception {
        Path path = dir.resolve("a.zarr");
        try (ZarrStoreWriter w = ZarrStoreWriter.create(path)) {
            FileChannel held = hold();
            Thread other = new Thread(() -> {
                try (held) {
                    Thread.sleep(400);
                } catch (Exception e) {
                    throw new IllegalStateException(e);
                }
            });
            other.start();
            w.commit();
            other.join();
        }
        assertTrue(Files.isRegularFile(path.resolve("zarr.json")));
        assertEquals(List.of(path), siblings());
    }

    @Test
    void aFileHeldForGoodStillFailsIt() throws Exception {
        Path path = dir.resolve("a.zarr");
        try (ZarrStoreWriter w = ZarrStoreWriter.create(path); FileChannel held = hold()) {
            assertThrows(AccessDeniedException.class, w::commit);
            assertTrue(held.isOpen());
        }
        assertFalse(Files.exists(path));
    }
}
