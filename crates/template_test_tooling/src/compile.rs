//   Copyright 2026 The Tari Project
//   SPDX-License-Identifier: BSD-3-Clause

use std::{
    collections::{BTreeMap, hash_map::DefaultHasher},
    env,
    ffi::{OsStr, OsString},
    fs,
    hash::{Hash, Hasher},
    io,
    io::ErrorKind,
    path::{Path, PathBuf},
    process,
    process::Command,
    thread,
};

use cargo_toml::{Manifest, Product};
use tari_engine::wasm::WasmModule;

pub fn compile_template<P>(package_dir: P, features: &[&str]) -> io::Result<WasmModule>
where P: AsRef<Path> {
    compile_template_internal(package_dir, features, None::<(String, String)>)
}

pub fn compile_template_with_envs<P, TEnvs, K, V>(
    package_dir: P,
    features: &[&str],
    envs: TEnvs,
) -> io::Result<WasmModule>
where
    P: AsRef<Path>,
    TEnvs: IntoIterator<Item = (K, V)>,
    K: AsRef<OsStr>,
    V: AsRef<OsStr>,
{
    compile_template_internal(package_dir, features, envs)
}

fn compile_template_internal<P, TEnvs, K, V>(package_dir: P, features: &[&str], envs: TEnvs) -> io::Result<WasmModule>
where
    P: AsRef<Path>,
    TEnvs: IntoIterator<Item = (K, V)>,
    K: AsRef<OsStr>,
    V: AsRef<OsStr>,
{
    let pkg_dir = package_dir.as_ref();
    if !pkg_dir.exists() {
        return Err(io::Error::new(
            ErrorKind::NotFound,
            format!("Package directory not found: {}", pkg_dir.display()),
        ));
    }

    let envs = envs
        .into_iter()
        .map(|(k, v)| (k.as_ref().to_os_string(), v.as_ref().to_os_string()))
        .collect::<Vec<_>>();

    let wasm_name = wasm_name(pkg_dir)?;
    let target_dir = target_dir(pkg_dir, &wasm_name, &target_dir_key(features, &envs))?;

    let mut command = Command::new("cargo");
    command
        .current_dir(pkg_dir)
        .envs(envs)
        .env("CARGO_TARGET_DIR", &target_dir)
        .args([
            "build",
            "--target",
            "wasm32-unknown-unknown",
            "--release",
            // Strip the `name`, `producers` and `target_features` custom sections the wasm
            // toolchain emits. `WasmModule::validate` rejects a published template that
            // carries any custom section other than `tari_tdef`, so templates must ship stripped.
            "--config",
            "profile.release.strip=\"symbols\"",
        ]);

    if !features.is_empty() {
        command.arg("--features");
        command.args(features.iter().map(ToString::to_string));
    }

    let output = command.output()?;
    if !output.status.success() {
        eprintln!("stdout:");
        eprintln!("{}", String::from_utf8_lossy(&output.stdout));
        eprintln!("stderr:");
        eprintln!("{}", String::from_utf8_lossy(&output.stderr));
        return Err(io::Error::other(format!(
            "Failed to compile package: {}",
            pkg_dir.display()
        )));
    }

    let path = target_dir
        .join("wasm32-unknown-unknown")
        .join("release")
        .join(wasm_name)
        .with_extension("wasm");

    let code = fs::read(path).map_err(|e| io::Error::other(format!("Failed to read wasm file: {}", e)))?;
    Ok(WasmModule::from_code(code))
}

fn wasm_name(pkg_dir: &Path) -> io::Result<String> {
    let manifest = Manifest::from_path(pkg_dir.join("Cargo.toml"))
        .map_err(|e| io::Error::other(format!("Failed to read Cargo.toml: {}", e)))?;
    let name = if let Some(Product { name: Some(name), .. }) = manifest.lib {
        // lib name (Cargo always replaces `-` with `_` in emitted `.wasm` filenames)
        name.replace('-', "_")
    } else if let Some(pkg) = manifest.package {
        // package name
        pkg.name.replace('-', "_")
    } else {
        // file name
        let canonical = fs::canonicalize(pkg_dir).map_err(|e| path_error("resolve template package", pkg_dir, e))?;
        canonical
            .file_name()
            .and_then(OsStr::to_str)
            .ok_or_else(|| {
                io::Error::new(
                    ErrorKind::InvalidInput,
                    format!("Cannot determine crate name from path: {}", pkg_dir.display()),
                )
            })?
            .replace('-', "_")
    };
    Ok(name)
}

/// Returns the cargo target directory to compile the template at `pkg_dir` into.
///
/// Under `cargo test` or nextest, the templates a test crate compiles share one target directory per key, below the
/// test crate's own `target`, so the dependencies they have in common compile once. Cargo names a template's wasm
/// after its lib name alone, so two templates with the same name would overwrite each other's artifact there. The
/// first template to claim a name in the shared directory owns it; any other template with that name compiles in a
/// target directory of its own, inside its package. A claim lasts as long as the shared directory, so a template
/// moved to a new path keeps its name's claim pointing at the old one and compiles in its own target directory until
/// the test crate's `target` is cleaned.
fn target_dir(pkg_dir: &Path, wasm_name: &str, key: &str) -> io::Result<PathBuf> {
    let pkg_dir = fs::canonicalize(pkg_dir).map_err(|e| path_error("resolve template package", pkg_dir, e))?;
    let own_target_dir = pkg_dir.join("target").join(key);
    let Some(manifest_dir) = env::var_os("CARGO_MANIFEST_DIR") else {
        return Ok(own_target_dir);
    };

    let shared_target_dir = Path::new(&manifest_dir).join("target").join("templates").join(key);
    let claims_dir = shared_target_dir.join("claims");
    fs::create_dir_all(&claims_dir).map_err(|e| path_error("create template claims directory", &claims_dir, e))?;
    let claim = claims_dir.join(wasm_name);
    let owner = pkg_dir.as_os_str().as_encoded_bytes();
    // The claim is written whole under a name of its own and then linked into place, so a reader never sees a
    // partial claim.
    let pending_claim = claims_dir.join(format!(".{wasm_name}.{}.{:?}", process::id(), thread::current().id()));
    fs::write(&pending_claim, owner).map_err(|e| path_error("write template claim", &pending_claim, e))?;
    let linked = fs::hard_link(&pending_claim, &claim);
    fs::remove_file(&pending_claim).map_err(|e| path_error("remove pending template claim", &pending_claim, e))?;
    match linked {
        Ok(()) => return Ok(shared_target_dir),
        Err(e) if e.kind() == ErrorKind::AlreadyExists => {},
        Err(e) => return Err(path_error("link template claim", &claim, e)),
    }

    let claimed_by = fs::read(&claim).map_err(|e| path_error("read template claim", &claim, e))?;
    if claimed_by == owner {
        Ok(shared_target_dir)
    } else {
        Ok(own_target_dir)
    }
}

fn path_error(action: &str, path: &Path, err: io::Error) -> io::Error {
    io::Error::new(err.kind(), format!("Failed to {action} {}: {err}", path.display()))
}

/// Builds a stable, per-(features, envs) subdirectory name for a cargo target directory.
///
/// Distinct feature sets and environments produce distinct cargo fingerprints yet the same
/// `release/<name>.wasm` output path. Giving each combination its own target directory prevents a
/// concurrent compile from replacing another's artifact while it is being read.
fn target_dir_key(features: &[&str], envs: &[(OsString, OsString)]) -> String {
    let mut features = features.to_vec();
    features.sort_unstable();
    features.dedup();

    // `Command::envs` applies entries in iteration order, so later entries with the same key
    // override earlier ones. Collecting into a `BTreeMap` normalizes both key order and shadowed
    // values so distinct effective environments never share a target directory.
    let envs: BTreeMap<&OsStr, &OsStr> = envs.iter().map(|(k, v)| (k.as_os_str(), v.as_os_str())).collect();

    if features.is_empty() && envs.is_empty() {
        return "default".to_string();
    }

    let mut hasher = DefaultHasher::new();
    features.hash(&mut hasher);
    envs.hash(&mut hasher);
    format!("{:016x}", hasher.finish())
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Barrier};

    use super::*;

    /// A shared target directory under a key of its own, removed when the test ends, pass or fail.
    struct SharedDir {
        key: String,
        path: PathBuf,
    }

    impl SharedDir {
        fn new(packages: &Path) -> Self {
            let key = packages.file_name().unwrap().to_str().unwrap().to_owned();
            let path = Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("target")
                .join("templates")
                .join(&key);
            Self { key, path }
        }
    }

    impl Drop for SharedDir {
        fn drop(&mut self) {
            let _ignore = fs::remove_dir_all(&self.path);
        }
    }

    fn package(packages: &Path, name: &str) -> PathBuf {
        let dir = packages.join(name);
        fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[test]
    fn a_second_template_with_a_claimed_name_compiles_in_its_own_target_dir() {
        let packages = tempfile::tempdir().unwrap();
        let shared = SharedDir::new(packages.path());
        let first = package(packages.path(), "first");
        let second = package(packages.path(), "second");

        assert_eq!(target_dir(&first, "same_name", &shared.key).unwrap(), shared.path);
        assert_eq!(target_dir(&first, "same_name", &shared.key).unwrap(), shared.path);
        assert_eq!(
            target_dir(&second, "same_name", &shared.key).unwrap(),
            fs::canonicalize(&second).unwrap().join("target").join(&shared.key)
        );
        assert_eq!(target_dir(&second, "other_name", &shared.key).unwrap(), shared.path);
    }

    #[test]
    fn concurrent_claims_give_the_shared_dir_to_every_caller_from_the_owning_package_only() {
        const THREADS: usize = 16;
        const ROUNDS: usize = 50;

        let packages = tempfile::tempdir().unwrap();
        let shared = SharedDir::new(packages.path());
        let owner = package(packages.path(), "owner");
        let others = (0..THREADS / 2)
            .map(|i| package(packages.path(), &format!("other_{i}")))
            .collect::<Vec<_>>();

        for round in 0..ROUNDS {
            let name = format!("name_{round}");
            let barrier = Arc::new(Barrier::new(THREADS));
            let handles = (0..THREADS)
                .map(|i| {
                    // Even threads compile the owning package, odd threads other packages with the same name.
                    let pkg_dir = if i % 2 == 0 {
                        owner.clone()
                    } else {
                        others[i / 2].clone()
                    };
                    let (barrier, name, key) = (barrier.clone(), name.clone(), shared.key.clone());
                    thread::spawn(move || {
                        barrier.wait();
                        (pkg_dir.clone(), target_dir(&pkg_dir, &name, &key).unwrap())
                    })
                })
                .collect::<Vec<_>>();

            let shared_by = handles
                .into_iter()
                .map(|h| h.join().unwrap())
                .filter(|(_, dir)| *dir == shared.path)
                .map(|(pkg_dir, _)| pkg_dir)
                .collect::<Vec<_>>();
            let first = &shared_by[0];
            assert!(
                shared_by.iter().all(|pkg_dir| pkg_dir == first),
                "round {round}: more than one package got the shared dir for one name: {shared_by:?}"
            );
            if *first == owner {
                assert_eq!(
                    shared_by.len(),
                    THREADS / 2,
                    "round {round}: a caller from the owning package missed the shared dir"
                );
            }
        }
    }

    #[test]
    fn wasm_name_normalizes_hyphens_and_handles_parent_dotdot_paths() {
        let tmp = tempfile::tempdir().unwrap();

        let implicit_lib = package(tmp.path(), "implicit-lib");
        fs::write(
            implicit_lib.join("Cargo.toml"),
            r#"
[package]
name = "my-hyphenated-template"
version = "0.1.0"
edition = "2024"

[lib]
crate-type = ["cdylib", "lib"]
"#,
        )
        .unwrap();
        assert_eq!(wasm_name(&implicit_lib).unwrap(), "my_hyphenated_template");

        let explicit_lib = package(tmp.path(), "explicit-lib");
        fs::write(
            explicit_lib.join("Cargo.toml"),
            r#"
[package]
name = "other"
version = "0.1.0"
edition = "2024"

[lib]
name = "custom-lib-name"
crate-type = ["cdylib", "lib"]
"#,
        )
        .unwrap();
        assert_eq!(wasm_name(&explicit_lib).unwrap(), "custom_lib_name");

        let fallback_dir = package(tmp.path(), "fallback-dir-name");
        fs::write(
            fallback_dir.join("Cargo.toml"),
            r#"
[lib]
crate-type = ["cdylib"]
"#,
        )
        .unwrap();
        let nested = fallback_dir.join("nested");
        fs::create_dir_all(&nested).unwrap();
        assert_eq!(wasm_name(&nested.join("..")).unwrap(), "fallback_dir_name");
    }

    #[test]
    fn target_dir_key_respects_last_write_wins_envs_and_deduplicates_features() {
        let env_one_then_two = [
            (OsString::from("CFG"), OsString::from("one")),
            (OsString::from("CFG"), OsString::from("two")),
        ];
        let env_two_then_one = [
            (OsString::from("CFG"), OsString::from("two")),
            (OsString::from("CFG"), OsString::from("one")),
        ];
        let env_two_only = [(OsString::from("CFG"), OsString::from("two"))];

        assert_ne!(
            target_dir_key(&[], &env_one_then_two),
            target_dir_key(&[], &env_two_then_one),
            "overridden env values in opposite order produce different effective environments"
        );
        assert_eq!(
            target_dir_key(&[], &env_one_then_two),
            target_dir_key(&[], &env_two_only),
            "shadowed earlier env entries must not change the target dir key"
        );
        assert_eq!(
            target_dir_key(&["feat_a", "feat_b", "feat_a"], &[]),
            target_dir_key(&["feat_b", "feat_a"], &[]),
            "duplicate feature flags must normalize to the same target dir key"
        );
    }
}
