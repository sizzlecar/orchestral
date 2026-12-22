//! Evaluator-side snapshot of the original filesystem provider. UTF-8 byte
//! counts and paths stay separate from instruction content.
use orchestral_core::project_instructions::{ProjectInstructionSource, ProjectInstructionsConfig};
use orchestral_project_instructions_fs::FileProjectInstructionSource;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let folders: Vec<String> = std::env::args().skip(1).collect();
    assert!(!folders.is_empty());
    let provider = FileProjectInstructionSource::new(ProjectInstructionsConfig::default())?;
    for item in provider.snapshot(&folders)? {
        println!("{}\t{}", item.content.len(), item.source);
    }
    Ok(())
}
