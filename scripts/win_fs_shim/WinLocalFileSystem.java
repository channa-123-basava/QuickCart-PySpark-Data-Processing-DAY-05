package quickcart.winfs;

import java.io.File;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.net.URI;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.RawLocalFileSystem;
import org.apache.hadoop.fs.permission.FsPermission;

/**
 * Pure-Java RawLocalFileSystem helper for running local Apache Spark / PySpark
 * CSV and Parquet writes on Windows when Hadoop winutils.exe is not installed.
 *
 * Only bypasses POSIX chmod/winutils permission calls on local development paths;
 * all actual file I/O, partitioning, Parquet encoding, and _SUCCESS commits are
 * executed natively by Apache Spark and Hadoop.
 */
public class WinLocalFileSystem extends RawLocalFileSystem {

    @Override
    public URI getUri() {
        return URI.create("file:///");
    }

    @Override
    public void setPermission(Path p, FsPermission permission) throws IOException {
        // No-op on Windows when winutils.exe is absent.
    }

    @Override
    public boolean mkdirs(Path f, FsPermission permission) throws IOException {
        File dir = pathToFile(f);
        if (dir.exists()) {
            return dir.isDirectory();
        }
        return dir.mkdirs() || dir.isDirectory();
    }

    @Override
    public FileStatus getFileStatus(Path f) throws IOException {
        File path = pathToFile(f);
        if (!path.exists()) {
            throw new FileNotFoundException("File " + f + " does not exist");
        }
        return new FileStatus(
            path.isDirectory() ? 0 : path.length(),
            path.isDirectory(),
            1,
            getDefaultBlockSize(f),
            path.lastModified(),
            path.lastModified(),
            path.isDirectory() ? FsPermission.getDirDefault() : FsPermission.getFileDefault(),
            "",
            "",
            makeQualified(f)
        );
    }

    @Override
    public FileStatus[] listStatus(Path f) throws IOException {
        File localf = pathToFile(f);
        if (!localf.exists()) {
            throw new FileNotFoundException("File " + f + " does not exist");
        }
        if (localf.isFile()) {
            return new FileStatus[]{ getFileStatus(f) };
        }
        String[] names = localf.list();
        if (names == null) {
            return new FileStatus[0];
        }
        FileStatus[] results = new FileStatus[names.length];
        for (int i = 0; i < names.length; i++) {
            results[i] = getFileStatus(new Path(f, names[i]));
        }
        return results;
    }
}
