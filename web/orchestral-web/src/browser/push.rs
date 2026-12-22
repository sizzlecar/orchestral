//! Only request permission synchronously from a settings button gesture.
use super::api::{ApiClient, ApiCredential};
use js_sys::{Promise, Reflect};
use serde_json::{json, Value};
use wasm_bindgen::{JsCast, JsValue};
use wasm_bindgen_futures::JsFuture;
use web_sys::{
    Notification, PushSubscription, PushSubscriptionOptionsInit, ServiceWorkerRegistration,
};

const UNSUPPORTED: &str = "请先将网页添加到 iPhone 主屏幕，再从主屏幕打开。需要支持通知的浏览器。";
const FAILED: &str = "无法连接设备通知服务，请稍后重试";

pub fn permission(enabled: bool) -> Result<Option<Promise>, String> {
    let window = super::platform::window()?;
    if !["Notification", "PushManager"]
        .iter()
        .all(|name| Reflect::has(window.as_ref(), &JsValue::from_str(name)).unwrap_or(false))
    {
        return Err(UNSUPPORTED.into());
    }
    if enabled {
        return Notification::request_permission()
            .map(Some)
            .map_err(|_| UNSUPPORTED.into());
    }
    Ok(None)
}

pub async fn update(credential: ApiCredential, permission: Option<Promise>) -> Result<(), String> {
    let enabling = permission.is_some();
    if let Some(permission) = permission {
        let result = JsFuture::from(permission).await.map_err(|_| FAILED)?;
        if result.as_string().as_deref() != Some("granted") {
            return Err("通知权限未开启，请在系统的通知设置中允许 Orchestral 发送通知".into());
        }
    }
    let navigator = super::platform::window()?.navigator();
    let registration = JsFuture::from(navigator.service_worker().get_registration())
        .await
        .map_err(|_| UNSUPPORTED)?
        .dyn_into::<ServiceWorkerRegistration>()
        .map_err(|_| UNSUPPORTED)?;
    let manager = registration.push_manager().map_err(|_| UNSUPPORTED)?;
    let existing = JsFuture::from(manager.get_subscription().map_err(|_| FAILED)?)
        .await
        .map_err(|_| FAILED)?
        .dyn_into::<PushSubscription>()
        .ok();
    if !enabling {
        if let Some(sub) = existing {
            ApiClient
                .update_push(&credential, json!({"unsubscribe":sub.endpoint()}))
                .await
                .map_err(|e| e.message)?;
            JsFuture::from(sub.unsubscribe().map_err(|_| FAILED)?)
                .await
                .map_err(|_| FAILED)?;
        }
        return Ok(());
    }
    let new = existing.is_none();
    let sub = match existing {
        Some(sub) => sub,
        None => {
            let key = ApiClient
                .push_key(&credential)
                .await
                .map_err(|e| e.message)?;
            let options = PushSubscriptionOptionsInit::new();
            options.set_user_visible_only(true);
            options.set_application_server_key_opt_str(Some(&key));
            JsFuture::from(
                manager
                    .subscribe_with_options(&options)
                    .map_err(|_| FAILED)?,
            )
            .await
            .map_err(|_| FAILED)?
            .dyn_into::<PushSubscription>()
            .map_err(|_| FAILED)?
        }
    };
    let value: Value = serde_wasm_bindgen::from_value(sub.to_json().map_err(|_| FAILED)?.into())
        .map_err(|_| FAILED)?;
    if let Err(error) = ApiClient
        .update_push(&credential, json!({"subscribe":value}))
        .await
    {
        if new {
            if let Ok(promise) = sub.unsubscribe() {
                let _ = JsFuture::from(promise).await;
            }
        }
        return Err(error.message);
    }
    Ok(())
}
