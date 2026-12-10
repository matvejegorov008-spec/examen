// Изменения внесены в ветке dev
use axum::{
    extract::{Path, State},
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::{delete, get, post},
    Json, Router,
};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::{mpsc, RwLock};
use uuid::Uuid;

#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct Note {
    pub id: Uuid,
    pub title: String,
    pub content: String,
    pub created_at: DateTime<Utc>,
}

#[derive(Deserialize, Clone, Debug)]
pub struct NotePayload {
    pub title: String,
    pub content: String,
}

#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct TaskStatus {
    pub task_id: Uuid,
    pub status: String,
    pub note_id: Option<Uuid>,
}

pub struct BackgroundTask {
    pub task_id: Uuid,
    pub note: Note,
}

#[derive(Clone)]
pub struct AppState {
    pub notes: Arc<RwLock<Vec<Note>>>,
    pub task_status: Arc<RwLock<HashMap<Uuid, TaskStatus>>>,
    pub task_tx: mpsc::Sender<BackgroundTask>,
}

pub enum AppError {
    NotFound,
    InternalError(String),
}

impl IntoResponse for AppError {
    fn into_response(self) -> Response {
        match self {
            AppError::NotFound => (
                StatusCode::NOT_FOUND,
                Json(serde_json::json!({"error": "Not found"})),
            ).into_response(),
            AppError::InternalError(msg) => (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(serde_json::json!({"error": msg})),
            ).into_response(),
        }
    }
}

async fn background_worker(mut rx: mpsc::Receiver<BackgroundTask>, state: AppState) {
    while let Some(task) = rx.recv().await {
        tokio::time::sleep(tokio::time::Duration::from_secs(2)).await;

        let note = task.note.clone();
        let task_id = task.task_id;

        // Сохраняем заметку в основное хранилище
        {
            let mut notes = state.notes.write().await;
            notes.push(note);
        }

        // Обновляем статус задачи
        {
            let mut statuses = state.task_status.write().await;
            if let Some(status) = statuses.get_mut(&task_id) {
                status.status = "saved".to_string();
            }
        }
    }
}

async fn create_note(
    State(state): State<AppState>,
    Json(payload): Json<NotePayload>,
) -> Result<(StatusCode, Json<TaskStatus>), AppError> {
    let task_id = Uuid::new_v4();
    let note = Note {
        id: Uuid::new_v4(),
        title: payload.title,
        content: payload.content,
        created_at: Utc::now(),
    };

    let status = TaskStatus {
        task_id,
        status: "queued".to_string(),
        note_id: Some(note.id),
    };

    state.task_status.write().await.insert(task_id, status.clone());

    let task = BackgroundTask { task_id, note };

    if state.task_tx.send(task).await.is_err() {
        return Err(AppError::InternalError("Failed to send task to worker".to_string()));
    }

    Ok((StatusCode::ACCEPTED, Json(status)))
}

async fn get_notes(State(state): State<AppState>) -> Json<Vec<Note>> {
    let notes = state.notes.read().await.clone();
    Json(notes)
}

async fn get_note(
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
) -> Result<Json<Note>, AppError> {
    let notes = state.notes.read().await;
    if let Some(note) = notes.iter().find(|n| n.id == id) {
        Ok(Json(note.clone()))
    } else {
        Err(AppError::NotFound)
    }
}

async fn delete_note(
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
) -> Result<StatusCode, AppError> {
    let mut notes = state.notes.write().await;
    let initial_len = notes.len();
    notes.retain(|n| n.id != id);

    if notes.len() < initial_len {
        Ok(StatusCode::OK)
    } else {
        Err(AppError::NotFound)
    }
}



async fn get_task_status(
    State(state): State<AppState>,
    Path(task_id): Path<Uuid>,
) -> Result<Json<TaskStatus>, AppError> {
    let statuses = state.task_status.read().await;
    if let Some(status) = statuses.get(&task_id) {
        Ok(Json(status.clone()))
    } else {
        Err(AppError::NotFound)
    }
}

#[tokio::main]
async fn main() {
    let (task_tx, task_rx) = mpsc::channel::<BackgroundTask>(100);

    let state = AppState {
        notes: Arc::new(RwLock::new(Vec::new())),
        task_status: Arc::new(RwLock::new(HashMap::new())),
        task_tx,
    };

    let worker_state = state.clone();
    tokio::spawn(async move {
        background_worker(task_rx, worker_state).await;
    });

    let app = Router::new()
        .route("/notes", post(create_note))
        .route("/notes", get(get_notes))
        .route("/notes/:id", get(get_note))
        .route("/notes/:id", delete(delete_note))
        //.route("/notes/async", post(create_note_async))
        .route("/status/:task_id", get(get_task_status))
        .with_state(state);

    let listener = match tokio::net::TcpListener::bind("127.0.0.1:3000").await {
        Ok(listener) => listener,
        Err(e) => {
            eprintln!("Ошибка привязки к порту: {}", e);
            return;
        }
    };

    println!("Сервер запущен на http://127.0.0.1:3000");
    if let Err(e) = axum::serve(listener, app).await {
        eprintln!("Критическая ошибка сервера: {}", e);
    }
}