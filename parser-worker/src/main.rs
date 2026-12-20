use std::io::{Read, Write};

use anyhow::{Context, Result, bail};
use kg_doc_parser::page_index_contracts::PageIndexSourceFormat;
use kg_doc_parser::page_index_pipeline::parse_page_index_document;
use kg_doc_parser::page_index_provider::{
    DeterministicPageIndexProvider, PageIndexMode, ProviderChatPageIndexProvider,
    page_index_response_format,
};
use kg_doc_parser::page_index_source_text::split_pages;
use kg_doc_parser::providers::{ProviderEndpointConfig, UreqProviderTransport};
use serde::Deserialize;
use serde_json::json;

#[derive(Deserialize)]
struct ParseRequest {
    document_id: String,
    title: String,
    raw_text: String,
    #[serde(default)]
    mode: Option<String>,
    #[serde(default)]
    provider: Option<ProviderEndpointConfig>,
}

fn main() -> Result<()> {
    let mut input = String::new();
    std::io::stdin()
        .read_to_string(&mut input)
        .context("read parser request")?;
    let request: ParseRequest = serde_json::from_str(&input).context("decode parser request")?;
    let mode = match request.mode.as_deref() {
        Some(value) => PageIndexMode::parse(value).context("parse page-index mode")?,
        None => PageIndexMode::Heuristic,
    };
    let result = match mode {
        PageIndexMode::Heuristic => parse_page_index_document(
            &request.document_id,
            &request.title,
            &request.raw_text,
            PageIndexSourceFormat::Markdown,
            mode,
            None,
        )?,
        PageIndexMode::Fake => {
            let provider = DeterministicPageIndexProvider::default();
            parse_page_index_document(
                &request.document_id,
                &request.title,
                &request.raw_text,
                PageIndexSourceFormat::Markdown,
                mode,
                Some(&provider),
            )?
        }
        provider_mode => {
            let Some(config) = request.provider else {
                bail!(
                    "page-index mode {} requires a provider config",
                    provider_mode.as_str()
                );
            };
            config
                .validate()
                .context("validate provider configuration")?;
            let transport = UreqProviderTransport;
            let provider = ProviderChatPageIndexProvider {
                config,
                transport: &transport,
                response_format: Some(page_index_response_format()),
            };
            parse_page_index_document(
                &request.document_id,
                &request.title,
                &request.raw_text,
                PageIndexSourceFormat::Markdown,
                mode,
                Some(&provider),
            )?
        }
    };
    let payload = json!({
        "semantic_tree": result.semantic_tree,
        "diagnostics": result.diagnostics,
        "source_pages": split_pages(&request.raw_text),
    });
    serde_json::to_writer(std::io::stdout().lock(), &payload)?;
    std::io::stdout().lock().flush()?;
    Ok(())
}
