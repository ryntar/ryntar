//! Directories that are there after a power failure.
use std::io::Result;
use std::path::{Path, PathBuf};

/// Makes the entries of a directory durable, where the filesystem can.
pub fn sync(dir: &Path) -> Result<()> {
    // (a relative path of one name is in the working directory)
    let dir = match dir.as_os_str().is_empty() {
        true => Path::new("."),
        false => dir,
    };
    match std::fs::File::open(dir).and_then(|d| d.sync_all()) {
        // (a filesystem that cannot sync a directory: the entries are as durable as it makes them)
        Err(e) if matches!(e.raw_os_error(), Some(libc::EINVAL) | Some(libc::ENOTSUP)) => Ok(()),
        r => r,
    }
}

/// Makes `dir` with those above it that are missing, and with `durable` their entries durable: an fsync of a file, or of
/// its directory, need not cover them. Where something fails what was made goes again: the next one has to find it
/// missing, or it would not sync it. `mode`: who may do what with the new ones, without what the umask takes away.
pub fn make(dir: &Path, durable: bool, mode: Option<u32>) -> Result<()> {
    let missing = |d: &&Path| !d.as_os_str().is_empty() && !d.exists();
    let new: Vec<PathBuf> = dir.ancestors().take_while(missing).map(Path::to_path_buf).collect();
    let mut made = Vec::new();
    let done = new.iter().rev().try_for_each(|d| {
        let mut b = std::fs::DirBuilder::new();
        #[cfg(unix)]
        if let Some(mode) = mode {
            std::os::unix::fs::DirBuilderExt::mode(&mut b, mode);
        }
        match b.create(d) {
            Ok(()) => made.push(d),
            // (another process was faster, and may not have synced it yet)
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists && d.is_dir() => {}
            Err(e) => return Err(e),
        }
        match d.parent().filter(|_| durable) {
            Some(p) => sync(p),
            None => Ok(()),
        }
    });
    if done.is_err() {
        for d in made.iter().rev() {
            let _ = std::fs::remove_dir(d);
        }
    }
    done
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    #[cfg_attr(miri, ignore = "Miri syncs no directories")]
    fn what_was_made_goes_where_the_rest_fails() {
        let root = std::env::temp_dir().join(format!("ryntar-dirs-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        // (a name that no filesystem takes)
        let long = root.join("a/b").join("x".repeat(5000));
        assert!(make(&long, true, None).is_err());
        assert!(!root.exists());
        make(&root.join("a/b"), true, Some(0o700)).unwrap();
        make(&root.join("a/b"), true, Some(0o700)).unwrap();
        #[cfg(unix)]
        for d in [&root, &root.join("a"), &root.join("a/b")] {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(d).unwrap().permissions().mode();
            assert_eq!(mode & 0o777, 0o700, "{}", d.display());
        }
        // (a file in the way)
        std::fs::write(root.join("f"), b"").unwrap();
        assert!(make(&root.join("f/g"), true, None).is_err());
        std::fs::remove_dir_all(&root).unwrap();
    }
}
