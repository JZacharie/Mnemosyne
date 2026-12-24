use axum::{http::StatusCode, routing::post, Router};
use clap::Parser;
use dotenvy::dotenv;
use sqlx::PgPool;
use std::net::SocketAddr;
use std::sync::Arc;
use tracing::{error, info};
use tracing_subscriber::{fmt, prelude::*, EnvFilter};

use axum::response::IntoResponse;
use axum::Json;
use mnemosyne::application::use_cases::aidlc::AidlcUseCase;
use mnemosyne::application::use_cases::auth::AuthUseCase;
use mnemosyne::application::use_cases::codebase::CodebaseUseCase;
use mnemosyne::application::use_cases::governance::GovernanceUseCase;
use mnemosyne::application::use_cases::indexing::IndexingUseCase;
use mnemosyne::application::use_cases::retrieval::RetrievalUseCase;
use mnemosyne::infrastructure::embedding::tei::TEIService;
use mnemosyne::infrastructure::repositories::file_scanner::LocalFileScanner;
use mnemosyne::infrastructure::repositories::memgraph::MemgraphRepository;
use mnemosyne::infrastructure::repositories::postgres_account::PostgresAccountRepository;
use mnemosyne::infrastructure::repositories::postgres_aidlc::PostgresAidlcRepository;
use mnemosyne::infrastructure::repositories::postgres_governance::PostgresGovernanceRepository;
use mnemosyne::infrastructure::repositories::postgres_memory_audit::PostgresMemoryAuditRepository;
use mnemosyne::infrastructure::repositories::qdrant::QdrantVectorStore;
use mnemosyne::infrastructure::repositories::redis_cache::AclPartitionedCache;
use mnemosyne::interfaces::http::acl_middleware::require_acl_middleware;
use mnemosyne::interfaces::http::aidlc_handlers::aidlc_routes;
use mnemosyne::interfaces::http::auth_handlers::login_handler;
use mnemosyne::interfaces::http::codebase_handlers::codebase_routes;
use mnemosyne::interfaces::http::file_handlers::{get_document_by_path_handler, get_file_handler};
use mnemosyne::interfaces::http::governance_handlers::governance_routes;
use mnemosyne::interfaces::http::memory_handlers::memory_routes;
use mnemosyne::interfaces::http::pipeline_handlers::{
    get_run_handler, indexing_stats_handler, list_runs_handler, retry_run_handler,
};
use mnemosyne::interfaces::http::query_handlers::{ollama_generate_proxy_handler, search_handler};
use mnemosyne::interfaces::http::talent_handlers::talent_routes;
use tower_http::cors::{Any, CorsLayer};

#[derive(Parser, Debug)]
#[command(author, version, about, long_about = None)]
struct Args {
    #[arg(
        long,
        env = "NFS_PATH",
        default_value = "/data/nfs",
        value_delimiter = ','
    )]
    paths: Vec<String>,

    #[arg(long, env = "DATABASE_URL")]
    database_url: String,

    #[arg(
        long,
        env = "QDRANT_URL",
        default_value = "http://qdrant.qdrant.svc.cluster.local:6333"
    )]
    qdrant_url: String,

    #[arg(long, env = "COLLECTION_NAME", default_value = "mnemosyne_docs")]
    collection_name: String,

    #[arg(long, env = "EMBEDDING_MODEL", default_value = "BAAI/bge-m3")]
    embedding_model: String,

    #[arg(
        long,
        env = "TEI_EMBEDDER_URL",
        default_value = "http://mnemosyne-tei-embedder.mnemosyne.svc.cluster.local"
    )]
    tei_embedder_url: String,

    #[arg(
        long,
        env = "TEI_RERANKER_URL",
        default_value = "http://mnemosyne-tei-reranker.mnemosyne.svc.cluster.local"
    )]
    tei_reranker_url: String,

    #[arg(long, env = "PYLOS_URL")]
    pylos_url: Option<String>,

    #[arg(long, env = "PYLOS_API_KEY")]
    pylos_api_key: Option<String>,

    #[arg(long, env = "OLLAMA_URL", default_value = "http://192.168.0.58:11434")]
    ollama_url: String,

    #[arg(long, env = "PVC_NAME", default_value = "unknown")]
    pvc_name: String,

    #[arg(long, env = "HTTP_PORT", default_value = "8080")]
    http_port: u16,

    #[arg(long, env = "ONESHOT", default_value = "false")]
    oneshot: bool,
}

use mnemosyne::domain::ports::EmbeddingService;
use mnemosyne::AppState;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    // Load .env file if it exists
    dotenv().ok();

    // Setup logging
    let filter = EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| EnvFilter::new("info,lopdf=error,pdf_extract=error"));

    tracing_subscriber::registry()
        .with(fmt::layer().with_writer(std::io::stderr))
        .with(filter)
        .init();

    let args = Args::parse();

    let pylos_url = args.pylos_url.or_else(|| std::env::var("LITELLM_URL").ok());
    let pylos_api_key = args
        .pylos_api_key
        .or_else(|| std::env::var("LITELLM_API_KEY").ok());

    info!("🧠 Mnemosyne Service starting...");
    info!("🚀 Using Qdrant at: {}", args.qdrant_url);
    if let Some(ref url) = pylos_url {
        info!("📡 Using Pylos/LiteLLM for embeddings at: {}", url);
    } else {
        info!("📡 Using TEI Embedder at: {}", args.tei_embedder_url);
    }
    info!("📡 Using TEI Reranker at: {}", args.tei_reranker_url);

    // Setup database pool for account management
    let pool = PgPool::connect(&args.database_url).await?;

    info!("⚙️ Running database migrations...");
    sqlx::migrate!("./migrations").run(&pool).await?;

    // Initialize adapters
    let file_scanner = Arc::new(LocalFileScanner::new(args.pvc_name));

    let tei_service = Arc::new(TEIService::new(
        args.tei_embedder_url,
        args.tei_reranker_url,
    ));

    let embedding_service: Arc<dyn EmbeddingService> = if let Some(ref url) = pylos_url {
        let api_key = pylos_api_key.clone().unwrap_or_default();
        Arc::new(
            mnemosyne::infrastructure::embedding::litellm::LiteLLMEmbeddingService::new(
                url.clone(),
                api_key,
                args.embedding_model.clone(),
            ),
        )
    } else {
        tei_service.clone()
    };

    let vector_store = Arc::new(QdrantVectorStore::new(&args.qdrant_url).await?);
    let account_repo = Arc::new(PostgresAccountRepository::new(pool.clone()));

    let llm_url = pylos_url
        .as_deref()
        .unwrap_or("http://litellm.litellm.svc.cluster.local:4000")
        .to_string();
    let llm_api_key = pylos_api_key.unwrap_or_default();
    let llm_model = std::env::var("LLM_MODEL").unwrap_or_else(|_| "gemini-3-flash".to_string());
    let llm_service = Arc::new(
        mnemosyne::infrastructure::embedding::litellm::LiteLLMTextService::new(
            llm_url,
            llm_api_key,
            llm_model,
        ),
    );

    // Initialize use cases
    let indexing_use_case = Arc::new(IndexingUseCase::new(
        file_scanner,
        embedding_service.clone(),
        vector_store.clone(),
        account_repo.clone(),
        llm_service.clone(),
    ));

    let auth_use_case = Arc::new(AuthUseCase::new(account_repo.clone(), account_repo.clone()));

    let retrieval_use_case = Arc::new(RetrievalUseCase::new(
        vector_store.clone(),
        embedding_service.clone(),
        tei_service.clone(),
    ));

    let governance_repo = Arc::new(PostgresGovernanceRepository::new(pool.clone()));
    let governance_use_case = Arc::new(GovernanceUseCase::new(
        governance_repo,
        vector_store.clone(),
        embedding_service.clone(),
    ));

    let aidlc_repo = Arc::new(PostgresAidlcRepository::new(pool.clone()));
    let aidlc_use_case = Arc::new(AidlcUseCase::new(aidlc_repo));

    let codebase_use_case = Arc::new(CodebaseUseCase::new(
        vector_store.clone(),
        embedding_service.clone(),
    ));

    let memory_audit_repo = Arc::new(PostgresMemoryAuditRepository::new(pool.clone()));
    let graph_repo = Arc::new(MemgraphRepository::from_env());
    let cache_repo = Arc::new(AclPartitionedCache::new());

    let state = AppState {
        auth_use_case,
        retrieval_use_case,
        indexing_use_case: indexing_use_case.clone(),
        governance_use_case,
        aidlc_use_case,
        codebase_use_case,
        pipeline_repo: account_repo.clone(),
        collection_name: args.collection_name.clone(),
        db_pool: pool.clone(),
        vector_store: vector_store.clone(),
        memory_audit_repo,
        graph_repo,
        cache_repo,
        ollama_url: args.ollama_url,
        nfs_paths: args.paths.clone(),
    };

    // Build Axum router
    let search_route = Router::new()
        .route("/api/search", post(search_handler))
        .layer(axum::middleware::from_fn_with_state(
            state.clone(),
            require_acl_middleware,
        ));

    let app = Router::new()
        .route("/health", axum::routing::get(health_handler))
        .route(
            "/api/indexing/stats",
            axum::routing::get(indexing_stats_handler),
        )
        .route("/api/auth/login", post(login_handler))
        .merge(search_route)
        .route("/api/generate", post(ollama_generate_proxy_handler))
        .route("/api/pipeline/runs", axum::routing::get(list_runs_handler))
        .route(
            "/api/pipeline/runs/{id}",
            axum::routing::get(get_run_handler),
        )
        .route("/api/pipeline/retry", post(retry_run_handler))
        .route("/api/file", axum::routing::get(get_file_handler))
        .route(
            "/api/documents/by-path",
            axum::routing::get(get_document_by_path_handler),
        )
        .merge(governance_routes())
        .merge(aidlc_routes())
        .merge(codebase_routes())
        .merge(talent_routes())
        .merge(memory_routes(state.clone()))
        .layer(
            CorsLayer::new()
                .allow_origin(Any)
                .allow_methods(Any)
                .allow_headers(Any),
        )
        .with_state(state);

    // Run initial indexing for each path
    if args.oneshot {
        for path in &args.paths {
            if let Err(e) = indexing_use_case.execute(path, &args.collection_name).await {
                error!("Error indexing path {}: {}", path, e);
            }
        }
        info!("🛑 Oneshot mode enabled, exiting...");
        return Ok(());
    } else {
        let indexing_clone = indexing_use_case.clone();
        let paths_clone = args.paths.clone();
        let collection_clone = args.collection_name.clone();
        tokio::spawn(async move {
            for path in paths_clone {
                if let Err(e) = indexing_clone.execute(&path, &collection_clone).await {
                    error!("Error indexing path {}: {}", path, e);
                }
            }
            info!("✨ Initial indexing job complete!");
        });
    }

    // Start HTTP server
    let addr = SocketAddr::from(([0, 0, 0, 0], args.http_port));
    let listener = tokio::net::TcpListener::bind(&addr).await?;
    info!("🌐 HTTP server listening on {}", addr);

    axum::serve(listener, app).await?;

    Ok(())
}

async fn health_handler() -> impl IntoResponse {
    (
        StatusCode::OK,
        Json(serde_json::json!({
            "status": "ok",
            "database": "up",
            "qdrant": "up"
        })),
    )
}
