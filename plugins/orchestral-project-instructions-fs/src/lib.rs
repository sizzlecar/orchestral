//! Compatible, bounded project instruction discovery.
//!
//! For each workspace, read the path from the nearest Git root down to that
//! workspace (only the workspace itself outside Git). Select the first nonempty
//! AGENTS.override.md, AGENTS.md, or configured fallback in each directory.
//! No global profile or unrelated descendant directory is read implicitly.

use std::collections::BTreeSet;
use std::fs;
use std::io::Read;
use std::path::Path;

use cap_std::fs::Dir;
use orchestral_core::project_instructions::{
    ProjectInstruction, ProjectInstructionError, ProjectInstructionSource,
    ProjectInstructionsConfig,
};

/// Filesystem source, installed by the application rather than the runtime.
pub struct FileProjectInstructionSource {
    config: ProjectInstructionsConfig,
}

impl FileProjectInstructionSource {
    pub fn new(config: ProjectInstructionsConfig) -> Result<Self, ProjectInstructionError> {
        config.validate()?;
        Ok(Self { config })
    }
}

impl ProjectInstructionSource for FileProjectInstructionSource {
    fn snapshot(
        &self,
        workspaces: &[String],
    ) -> Result<Vec<ProjectInstruction>, ProjectInstructionError> {
        if !self.config.enabled {
            return Ok(Vec::new());
        }
        let mut directories = BTreeSet::new();
        for workspace in workspaces {
            let workspace = fs::canonicalize(workspace).map_err(source_error)?;
            if !workspace.is_dir() {
                return Err(ProjectInstructionError::Invalid(format!(
                    "workspace is not a directory: {}",
                    workspace.display()
                )));
            }
            let root = workspace
                .ancestors()
                .find(|directory| directory.join(".git").exists())
                .unwrap_or(&workspace);
            for directory in workspace.ancestors() {
                directories.insert(directory.to_path_buf());
                if directory == root {
                    break;
                }
            }
        }
        // Path ordering puts each ancestor before its descendants, independent
        // of workspace argument order. Each directory contributes at most once.
        let mut documents = Vec::new();
        let mut remaining = self.config.max_bytes;
        for directory in directories {
            let dir = Dir::open_ambient_dir(&directory, cap_std::ambient_authority())
                .map_err(source_error)?;
            let names = ["AGENTS.override.md", "AGENTS.md"]
                .into_iter()
                .chain(self.config.fallback_filenames.iter().map(String::as_str));
            for name in names {
                let path = directory.join(name);
                match dir.symlink_metadata(name) {
                    Ok(_) => {}
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
                    Err(error) => return Err(file_error(&path, error)),
                }
                // cap-std resolves symlinks beneath this directory. Support
                // common AGENTS.md -> CLAUDE.md aliases without following a
                // link into another directory's private files.
                let metadata = dir
                    .metadata(name)
                    .map_err(|error| file_error(&path, error))?;
                if !metadata.is_file() {
                    return Err(file_error(
                        &path,
                        "instruction source must be a regular file",
                    ));
                }
                let file = dir.open(name).map_err(|error| file_error(&path, error))?;
                if !file.metadata().map_err(source_error)?.is_file() {
                    return Err(file_error(
                        &path,
                        "instruction source must be a regular file",
                    ));
                }
                let oversized = || {
                    file_error(
                        &path,
                        format!(
                            "project instructions exceed agent.project_instructions.max_bytes ({})",
                            self.config.max_bytes
                        ),
                    )
                };
                // Bound each candidate before testing for whitespace. Only a
                // selected document spends the shared instruction budget.
                let mut bytes = Vec::new();
                file.take(self.config.max_bytes + 1)
                    .read_to_end(&mut bytes)
                    .map_err(|error| file_error(&path, error))?;
                if bytes.len() as u64 > self.config.max_bytes {
                    return Err(oversized());
                }
                let content = String::from_utf8(bytes).map_err(|error| file_error(&path, error))?;
                if content.trim().is_empty() {
                    continue;
                }
                remaining = remaining
                    .checked_sub(content.len() as u64)
                    .ok_or_else(oversized)?;
                documents.push(ProjectInstruction {
                    source: path_text(&path)?,
                    scope: path_text(&directory)?,
                    content,
                });
                break;
            }
        }
        Ok(documents)
    }
}

fn path_text(path: &Path) -> Result<String, ProjectInstructionError> {
    path.to_str().map(str::to_owned).ok_or_else(|| {
        ProjectInstructionError::Invalid(format!(
            "instruction path is not UTF-8: {}",
            path.display()
        ))
    })
}

fn source_error(error: impl std::fmt::Display) -> ProjectInstructionError {
    ProjectInstructionError::Source(error.to_string())
}

fn file_error(path: &Path, error: impl std::fmt::Display) -> ProjectInstructionError {
    source_error(format!("{}: {error}", path.display()))
}

/// Probe a bounded set of names without listing the directory or opening
/// documents. Missing or inaccessible metadata never prevents a Run.
pub fn documentation_names(workspace: &Path) -> Vec<&'static str> {
    use orchestral_core::project_instructions::PROJECT_DOCUMENTATION_NAMES;
    let Ok(dir) = Dir::open_ambient_dir(workspace, cap_std::ambient_authority()) else {
        return Vec::new();
    };
    PROJECT_DOCUMENTATION_NAMES
        .iter()
        .copied()
        .filter(|name| {
            dir.symlink_metadata(name)
                .is_ok_and(|m| m.is_file() && m.len() > 0)
        })
        .collect()
}

/// Load explicitly named UTF-8 reference files under the primary workspace.
/// No ancestor traversal, fallback discovery, symlink expansion or partial files.
pub fn reference_snapshot(
    workspace: &Path,
    names: &[String],
) -> Result<Vec<orchestral_core::project_instructions::ProjectReference>, ProjectInstructionError> {
    use cap_primitives::fs::{open_dir_nofollow, FollowSymlinks, OpenOptions};
    use orchestral_core::project_instructions::ProjectReference;
    if names.is_empty() {
        return Ok(Vec::new());
    }
    let root = Dir::open_ambient_dir(workspace, cap_std::ambient_authority())
        .map_err(source_error)?
        .into_std_file();
    let mut seen = BTreeSet::new();
    let mut remaining = 16 * 1024_u64;
    let mut references = Vec::new();
    for name in names {
        let path = Path::new(name);
        if name.chars().any(char::is_control)
            || name.contains(['\\', ':'])
            || name.split('/').any(|s| matches!(s, "" | "." | ".."))
            || !seen.insert(name)
        {
            return Err(file_error(
                path,
                "expected a unique workspace-relative reference path",
            ));
        }
        let mut parent = root.try_clone().map_err(source_error)?;
        let mut components = name.rsplitn(2, '/');
        let leaf = components.next().expect("nonempty relative reference");
        if let Some(directory) = components.next() {
            for component in directory.split('/') {
                parent = open_dir_nofollow(&parent, Path::new(component))
                    .map_err(|e| file_error(path, e))?;
            }
        }
        let dir = Dir::from_std_file(parent);
        let metadata = dir
            .symlink_metadata(leaf)
            .map_err(|e| file_error(path, e))?;
        if !metadata.is_file() {
            return Err(file_error(path, "reference must be a regular file"));
        }
        let mut options = OpenOptions::new();
        options.read(true)._cap_fs_ext_follow(FollowSymlinks::No);
        let file = dir
            .open_with(leaf, &options)
            .map_err(|e| file_error(path, e))?;
        if !file.metadata().map_err(source_error)?.is_file() {
            return Err(file_error(path, "reference must be a regular file"));
        }
        let mut content = String::new();
        file.take(remaining + 1)
            .read_to_string(&mut content)
            .map_err(|e| file_error(path, e))?;
        remaining = remaining
            .checked_sub(content.len() as u64)
            .ok_or_else(|| file_error(path, "project references exceed 16 KiB total"))?;
        if content.contains('\0') || content.trim().is_empty() {
            return Err(file_error(path, "expected nonempty text"));
        }
        references.push(ProjectReference {
            source: name.clone(),
            content,
        });
    }
    Ok(references)
}
