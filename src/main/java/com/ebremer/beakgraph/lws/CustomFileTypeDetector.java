package com.ebremer.beakgraph.lws;

import java.nio.file.Path;
import java.nio.file.spi.FileTypeDetector;
import java.util.Map;

/**
 * Media types by file extension for the served storage tree (registered as a
 * {@link FileTypeDetector} service, so {@code Files.probeContentType} answers
 * the same on every platform). HDF5 and HDF4 files have the types The HDF
 * Group registered with IANA on 2026-03-17 ({@code application/x-hdf5}, used
 * before, never was registered); the common RDF, text, image and archive
 * extensions are covered so a listing does not label them
 * {@code application/octet-stream} (BG-52).
 */
public class CustomFileTypeDetector extends FileTypeDetector {

    /** Media type of a BeakGraph / HDF5 file. */
    public static final String HDF5 = "application/vnd.hdfgroup.hdf5";

    /** Media type of an HDF4 file. */
    public static final String HDF4 = "application/vnd.hdfgroup.hdf4";

    /**
     * What HDF files were typed as before {@link #HDF5} and {@link #HDF4}
     * were registered: a metadata cache that still says so is stale
     * ({@link LWSMetadataGenerator#modelSignature}).
     */
    static final java.util.List<String> RETIRED = java.util.List.of("application/x-hdf5", "application/x-hdf");

    private static final Map<String, String> TYPE_MAP = Map.ofEntries(
        Map.entry("h5",       HDF5),
        Map.entry("hdf5",     HDF5),
        Map.entry("h4",       HDF4),
        Map.entry("hdf",      HDF4),
        Map.entry("json",     "application/json"),
        Map.entry("jsonld",   "application/ld+json"),
        Map.entry("avro",     "application/avro"),
        Map.entry("parquet",  "application/vnd.apache.parquet"),
        Map.entry("ttl",      "text/turtle"),
        Map.entry("nt",       "application/n-triples"),
        Map.entry("nq",       "application/n-quads"),
        Map.entry("trig",     "application/trig"),
        Map.entry("rdf",      "application/rdf+xml"),
        Map.entry("xml",      "application/xml"),
        Map.entry("csv",      "text/csv"),
        Map.entry("tsv",      "text/tab-separated-values"),
        Map.entry("txt",      "text/plain"),
        Map.entry("md",       "text/markdown"),
        Map.entry("html",     "text/html"),
        Map.entry("htm",      "text/html"),
        Map.entry("png",      "image/png"),
        Map.entry("jpg",      "image/jpeg"),
        Map.entry("jpeg",     "image/jpeg"),
        Map.entry("gif",      "image/gif"),
        Map.entry("svg",      "image/svg+xml"),
        Map.entry("tif",      "image/tiff"),
        Map.entry("tiff",     "image/tiff"),
        Map.entry("pdf",      "application/pdf"),
        Map.entry("zip",      "application/zip"),
        Map.entry("gz",       "application/gzip")
    );

    @Override
    public String probeContentType(Path path) {
        String name = path.getFileName().toString();
        int dot = name.lastIndexOf('.');
        if (dot == -1) return null;
        String ext = name.substring(dot + 1).toLowerCase(java.util.Locale.ROOT);
        return TYPE_MAP.get(ext);
    }
}
