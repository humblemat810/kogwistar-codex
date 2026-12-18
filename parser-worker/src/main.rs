use std::io::{Read, Write};

use anyhow::{Context, Result};
use kg_doc_parser::page_index_contracts::PageIndexSourceFormat;
use kg_doc_parser::page_index_pipeline::parse_page_index_document_heuristic;
use kg_doc_parser::page_index_source_text::split_pages;
use serde::Deserialize;
use serde_json::json;

#[derive(Deserialize)]
struct ParseRequest {
    document_id: String,
    title: String,
    raw_text: String,
}

fn main() -> Result<()> {
    let mut input = String::new();
    std::io::stdin()
        .read_to_string(&mut input)
        .context("read parser request")?;
    let request: ParseRequest = serde_json::from_str(&input).context("decode parser request")?;
    let result = parse_page_index_document_heuristic(
        &request.document_id,
        &request.title,
        &request.raw_text,
        PageIndexSourceFormat::Markdown,
    )?;
    let payload = json!({
        "semantic_tree": result.semantic_tree,
        "diagnostics": result.diagnostics,
        "source_pages": split_pages(&request.raw_text),
    });
    serde_json::to_writer(std::io::stdout().lock(), &payload)?;
    std::io::stdout().lock().flush()?;
    Ok(())
}
