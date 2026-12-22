//! Session-scoped viewport following. Layout observers, rather than a timer,
//! cover delayed Dioxus commits, images, fonts, and viewport resizing.

use std::cell::{Cell, RefCell};
use std::collections::BTreeMap;
use std::rc::Rc;

use wasm_bindgen::{closure::Closure, JsCast};
use web_sys::{Element, Event, HtmlElement, MutationObserver, ResizeObserver};

const FOLLOW_EDGE_PX: i32 = 24;
const HISTORY_EDGE_PX: i32 = 160;

thread_local! {
    static VIEWPORTS: RefCell<BTreeMap<String, Rc<TimelineViewport>>> = const { RefCell::new(BTreeMap::new()) };
    static GENERATION: Cell<u64> = const { Cell::new(0) };
}

pub struct TimelineScrollAnchor {
    generation: u64,
    element: Option<Element>,
    offset: f64,
    scroll_top: i32,
    scroll_height: i32,
}

const POSITIONS: &str = "orch.positions.v1";

#[derive(serde::Serialize, serde::Deserialize)]
struct Position {
    session: String,
    message: String,
    offset: f64,
}

struct TimelineViewport {
    restoring: RefCell<Option<Position>>,
    scope: String,
    session_key: String,
    generation: u64,
    element: RefCell<Option<HtmlElement>>,
    content: RefCell<Option<Element>>,
    following: Cell<bool>,
    navigation: Cell<u64>,
    last_top: Cell<i32>,
    gesture_start_top: Cell<Option<i32>>,
    anchor_pending: Cell<bool>,
    anchor: RefCell<Option<TimelineScrollAnchor>>,
    frame: Cell<Option<i32>>,
    frame_callback: Closure<dyn FnMut(f64)>,
    mutation: Option<MutationObserver>,
    _mutation_callback: Closure<dyn FnMut(js_sys::Array)>,
    resize: Option<ResizeObserver>,
    _resize_callback: Closure<dyn FnMut()>,
    input_callback: Closure<dyn FnMut(Event)>,
    scroll_callback: Closure<dyn FnMut(Event)>,
}

const INPUT_EVENTS: [&str; 4] = ["wheel", "touchstart", "pointerdown", "keydown"];

impl TimelineViewport {
    fn create(scope: &str, session_key: &str, generation: u64) -> Option<Rc<Self>> {
        let document = web_sys::window()?.document()?;
        let root = document.document_element()?;
        let viewport = Rc::new_cyclic(|weak: &std::rc::Weak<Self>| {
            let frame_weak = weak.clone();
            let frame_callback = Closure::new(move |_time| {
                if let Some(viewport) = frame_weak.upgrade() {
                    viewport.frame.set(None);
                    viewport.apply_layout();
                }
            });
            let mutation_weak = weak.clone();
            let mutation_callback = Closure::new(move |records: js_sys::Array| {
                if let Some(viewport) = mutation_weak.upgrade() {
                    let relevant = viewport.current_element().is_none_or(|element| {
                        records.iter().any(|record| {
                            record
                                .unchecked_into::<web_sys::MutationRecord>()
                                .target()
                                .is_some_and(|target| {
                                    element.contains(Some(&target))
                                        || target.contains(Some(&element))
                                })
                        })
                    });
                    if relevant {
                        viewport.schedule();
                    }
                }
            });
            let resize_weak = weak.clone();
            let resize_callback = Closure::new(move || {
                if let Some(viewport) = resize_weak.upgrade() {
                    viewport.schedule();
                }
            });
            let input_weak = weak.clone();
            let input_callback = Closure::new(move |event: Event| {
                if let Some(viewport) = input_weak.upgrade() {
                    viewport.restoring.borrow_mut().take();
                    viewport.anchor_pending.set(false);
                    viewport.anchor.borrow_mut().take();
                    // Stop before the next animation frame can override an
                    // upward wheel gesture while new content is arriving.
                    let upward_wheel = event
                        .dyn_ref::<web_sys::WheelEvent>()
                        .is_some_and(|event| event.delta_y() < 0.0);
                    if event.type_() == "touchstart" || upward_wheel {
                        viewport
                            .gesture_start_top
                            .set(Some(viewport.last_top.get()));
                    }
                    let upward_key =
                        event
                            .dyn_ref::<web_sys::KeyboardEvent>()
                            .is_some_and(|event| {
                                matches!(event.key().as_str(), "ArrowUp" | "PageUp" | "Home")
                                    || event.key() == " " && event.shift_key()
                            });
                    if upward_wheel || upward_key {
                        viewport.following.set(false);
                    }
                    viewport.schedule();
                }
            });
            let scroll_weak = weak.clone();
            let scroll_callback = Closure::new(move |_event: Event| {
                if let Some(viewport) = scroll_weak.upgrade() {
                    viewport.observe_scroll();
                }
            });
            let saved: Vec<Position> = if super::focus_layout() {
                super::super::storage::load_tab(POSITIONS)
            } else {
                Vec::new()
            };
            let restoring = saved.into_iter().find(|p| p.session == session_key);
            Self {
                following: Cell::new(restoring.is_none()),
                restoring: RefCell::new(restoring),
                scope: scope.to_owned(),
                session_key: session_key.to_owned(),
                generation,
                element: RefCell::new(None),
                content: RefCell::new(None),

                navigation: Cell::new(0),
                last_top: Cell::new(0),
                gesture_start_top: Cell::new(None),
                anchor_pending: Cell::new(false),
                anchor: RefCell::new(None),
                frame: Cell::new(None),
                frame_callback,
                mutation: MutationObserver::new(mutation_callback.as_ref().unchecked_ref()).ok(),
                _mutation_callback: mutation_callback,
                resize: ResizeObserver::new(resize_callback.as_ref().unchecked_ref()).ok(),
                _resize_callback: resize_callback,
                input_callback,
                scroll_callback,
            }
        });
        let options = web_sys::MutationObserverInit::new();
        options.set_child_list(true);
        options.set_character_data(true);
        options.set_subtree(true);
        options.set_attributes(true);
        options.set_attribute_filter(&js_sys::Array::of1(&"data-timeline-session".into()));
        // Session selection can precede mounting the transcript. Observe the
        // document so its eventual commit also attaches layout observers.
        if let Some(mutation) = &viewport.mutation {
            let _ = mutation.observe_with_options(&root, &options);
        }
        viewport.schedule();
        Some(viewport)
    }

    fn schedule(&self) {
        if self.frame.get().is_none() {
            if let Some(window) = web_sys::window() {
                self.frame.set(
                    window
                        .request_animation_frame(self.frame_callback.as_ref().unchecked_ref())
                        .ok(),
                );
            }
        }
    }

    fn detach(&self) {
        if let Some(resize) = &self.resize {
            resize.disconnect();
        }
        if let Some(element) = self.element.borrow_mut().take() {
            for event in INPUT_EVENTS {
                let _ = element.remove_event_listener_with_callback(
                    event,
                    self.input_callback.as_ref().unchecked_ref(),
                );
            }
            let _ = element.remove_event_listener_with_callback(
                "scroll",
                self.scroll_callback.as_ref().unchecked_ref(),
            );
        }
        self.content.borrow_mut().take();
    }

    fn current_element(&self) -> Option<HtmlElement> {
        let element = web_sys::window()?
            .document()?
            .query_selector(&format!(
                ".message-list[data-timeline-scope='{}']",
                self.scope
            ))
            .ok()??;
        if element.get_attribute("data-timeline-session").as_deref()
            != Some(self.session_key.as_str())
        {
            return None;
        }
        element.dyn_into().ok()
    }

    fn apply_layout(&self) {
        let Some(element) = self.current_element() else {
            return;
        };
        let content = element
            .query_selector("[data-timeline-content]")
            .ok()
            .flatten();
        if self.element.borrow().as_ref() != Some(&element) || *self.content.borrow() != content {
            self.detach();
            let options = web_sys::AddEventListenerOptions::new();
            options.set_passive(true);
            for event in INPUT_EVENTS {
                let _ = element.add_event_listener_with_callback_and_add_event_listener_options(
                    event,
                    self.input_callback.as_ref().unchecked_ref(),
                    &options,
                );
            }
            let _ = element.add_event_listener_with_callback(
                "scroll",
                self.scroll_callback.as_ref().unchecked_ref(),
            );
            if let Some(resize) = &self.resize {
                resize.observe(&element);
                if let Some(content) = &content {
                    resize.observe(content);
                }
            }
            *self.element.borrow_mut() = Some(element.clone());
            *self.content.borrow_mut() = content;
        }
        if element.client_height() == 0 {
            return;
        }
        // Restore against the actual message after rendering, even when
        // the session now lives in the other pane or images resize later.
        let target = self.restoring.borrow().as_ref().and_then(|saved| {
            let children = content_children(self)?;
            let node = (0..children.length())
                .filter_map(|i| children.item(i))
                .find(|node| {
                    node.get_attribute("data-reader-key").as_ref() == Some(&saved.message)
                })?;
            Some((node, saved.offset))
        });
        if let Some((node, offset)) = target {
            self.restoring.borrow_mut().take();
            *self.anchor.borrow_mut() = Some(TimelineScrollAnchor {
                generation: self.generation,
                element: Some(node),
                offset,
                scroll_top: element.scroll_top(),
                scroll_height: element.scroll_height(),
            });
        }
        if let Some(anchor) = self.anchor.borrow().as_ref() {
            let top = match anchor
                .element
                .as_ref()
                .filter(|node| element.contains(Some(node)))
            {
                Some(node) => {
                    let offset = node.get_bounding_client_rect().top()
                        - element.get_bounding_client_rect().top();
                    element.scroll_top() + (offset - anchor.offset).round() as i32
                }
                None => anchor
                    .scroll_top
                    .saturating_add(element.scroll_height().saturating_sub(anchor.scroll_height)),
            };
            element.set_scroll_top(top);
        } else if self.following.get() && !self.anchor_pending.get() {
            let end = element
                .scroll_height()
                .saturating_sub(element.client_height());
            if element.scroll_top() < end {
                element.set_scroll_top(end);
            }
        }
        let end = (element.scroll_height() - element.client_height()).max(0);
        self.last_top.set(element.scroll_top().clamp(0, end));
    }

    fn observe_scroll(&self) {
        let Some(element) = self.current_element() else {
            return;
        };
        if element.client_height() == 0 {
            return;
        }
        // iOS reports overscroll past both edges. Its rebound, a tap on
        // the transcript, and growth below the reader are not scroll-up.
        let end = (element.scroll_height() - element.client_height()).max(0);
        let top = element.scroll_top().clamp(0, end);
        let previous = self.last_top.get();
        if !self.anchor_pending.get() {
            // Momentum scrolling and accessibility navigation can reach the
            // bottom without another touchstart after a prepend. Layout writes
            // already updated last_top, so only a subsequent movement wins.
            if top > previous && near_end(&element) && !self.following.replace(true) {
                self.gesture_start_top.set(None);
                self.anchor.borrow_mut().take();
                self.navigation.set(self.navigation.get().wrapping_add(1));
                self.schedule();
            } else if top < previous.saturating_sub(1) && !near_end(&element) {
                self.following.set(false);
            }
        }
        self.last_top.set(top);
    }
}

impl Drop for TimelineViewport {
    fn drop(&mut self) {
        if let Some(mutation) = &self.mutation {
            mutation.disconnect();
        }
        self.detach();
        if let (Some(window), Some(frame)) = (web_sys::window(), self.frame.take()) {
            let _ = window.cancel_animation_frame(frame);
        }
    }
}

fn near_end(element: &HtmlElement) -> bool {
    element
        .scroll_height()
        .saturating_sub(element.client_height())
        .saturating_sub(element.scroll_top())
        <= FOLLOW_EDGE_PX
}

/// Starts a new viewport generation, invalidating old session callbacks and anchors.
pub fn begin_timeline_session(scope: &str, session_key: &str) {
    let generation = GENERATION.with(|counter| {
        let value = counter.get().wrapping_add(1);
        counter.set(value);
        value
    });
    VIEWPORTS.with(|slots| {
        slots.borrow_mut().remove(scope);
        if let Some(viewport) = TimelineViewport::create(scope, session_key, generation) {
            slots.borrow_mut().insert(scope.to_owned(), viewport);
        }
    });
}

/// Releases observers and pending layout work when the conversation unmounts.
pub fn end_timeline_session(scope: &str) {
    VIEWPORTS.with(|slots| slots.borrow_mut().remove(scope));
}

pub fn set_timeline_follow(scope: &str, follow: bool) {
    VIEWPORTS.with(|slots| {
        if let Some(viewport) = slots.borrow().get(scope) {
            viewport.following.set(follow);
            if follow {
                viewport.gesture_start_top.set(None);
                viewport.restoring.borrow_mut().take();
                viewport.anchor_pending.set(false);
                viewport.anchor.borrow_mut().take();
                viewport.schedule();
            }
        }
    });
}

/// Explicit latest-message navigation also follows subsequent layout growth.
pub fn scroll_timeline_to_end(scope: &str) {
    VIEWPORTS.with(|slots| {
        if let Some(viewport) = slots.borrow().get(scope) {
            viewport
                .navigation
                .set(viewport.navigation.get().wrapping_add(1));
        }
    });
    set_timeline_follow(scope, true);
}

/// A slow history response may change content but must never undo a later
/// jump to the live edge, or restore a position into a reopened session.
pub fn timeline_navigation(scope: &str) -> Option<(u64, u64)> {
    VIEWPORTS.with(|slots| {
        slots
            .borrow()
            .get(scope)
            .map(|viewport| (viewport.generation, viewport.navigation.get()))
    })
}

pub fn timeline_is_near_end(scope: &str) -> bool {
    VIEWPORTS.with(|slots| {
        slots
            .borrow()
            .get(scope)
            .and_then(|viewport| viewport.current_element())
            .is_none_or(|element| near_end(&element))
    })
}

/// Unlike a geometry-only check, content growth does not imply user scrolling.
pub fn timeline_should_follow(scope: &str) -> bool {
    VIEWPORTS.with(|slots| {
        slots.borrow().get(scope).is_none_or(|viewport| {
            viewport.observe_scroll();
            viewport.following.get() && !viewport.anchor_pending.get()
        })
    })
}

/// Consume at most one request per upward gesture. Layout changes and
/// restoring a saved position must never walk through the history by themselves.
pub fn take_history_gesture(scope: &str) -> bool {
    VIEWPORTS.with(|slots| {
        let slots = slots.borrow();
        let Some(viewport) = slots.get(scope) else {
            return false;
        };
        let top = viewport.last_top.get();
        if top <= HISTORY_EDGE_PX
            && viewport
                .gesture_start_top
                .get()
                .is_some_and(|start| top < start)
        {
            viewport.gesture_start_top.set(None);
            return true;
        }
        false
    })
}

pub fn timeline_scroll_anchor(
    scope: &str,
    navigation: Option<(u64, u64)>,
) -> Option<TimelineScrollAnchor> {
    if navigation.is_none() || timeline_navigation(scope) != navigation {
        return None;
    }
    VIEWPORTS.with(|slots| {
        let slots = slots.borrow();
        let viewport = slots.get(scope)?;
        if viewport.restoring.borrow().is_some() {
            return None;
        }
        let element = viewport.current_element()?;
        let rect = element.get_bounding_client_rect();
        let content = viewport.content.borrow();
        let children = content.as_ref()?.children();
        let visible = (0..children.length())
            .filter_map(|index| children.item(index))
            .filter(|child| {
                !child
                    .matches(".history-pagination, .timeline-skeleton")
                    .unwrap_or(false)
            })
            .find(|child| child.get_bounding_client_rect().bottom() > rect.top());
        let offset = visible.as_ref().map_or(0.0, |child| {
            child.get_bounding_client_rect().top() - rect.top()
        });
        viewport.following.set(false);
        viewport.anchor_pending.set(true);
        viewport.anchor.borrow_mut().take();
        Some(TimelineScrollAnchor {
            generation: viewport.generation,
            element: visible,
            offset,
            scroll_top: element.scroll_top(),
            scroll_height: element.scroll_height(),
        })
    })
}

/// Restore after the actual commit, and retain the visible item across delayed
/// image/layout growth. A user gesture releases the anchor immediately.
pub fn restore_timeline_scroll_anchor(scope: &str, anchor: TimelineScrollAnchor) {
    VIEWPORTS.with(|slots| {
        if let Some(viewport) = slots
            .borrow()
            .get(scope)
            .filter(|viewport| viewport.generation == anchor.generation)
        {
            viewport.anchor_pending.set(false);
            *viewport.anchor.borrow_mut() = Some(anchor);
            viewport.schedule();
        }
    });
}

fn content_children(viewport: &TimelineViewport) -> Option<web_sys::HtmlCollection> {
    Some(viewport.content.borrow().as_ref()?.children())
}

pub fn save_timeline_position(scope: &str) {
    if !super::focus_layout() {
        return;
    }
    VIEWPORTS.with(|slots| {
        let slots = slots.borrow();
        let Some(view) = slots.get(scope) else { return };
        if view.restoring.borrow().is_some() {
            return;
        }
        let Some(element) = view.current_element() else {
            return;
        };
        if element.client_height() == 0 {
            return;
        }
        let Some(children) = content_children(view) else {
            return;
        };
        let mut saved: Vec<Position> = super::super::storage::load_tab(POSITIONS);
        saved.retain(|p| p.session != view.session_key);
        if !view.following.get() {
            let top = element.get_bounding_client_rect().top();
            let mut nearest = None;
            for node in (0..children.length()).filter_map(|i| children.item(i)) {
                let Some(message) = node.get_attribute("data-reader-key") else {
                    continue;
                };
                let rect = node.get_bounding_client_rect();
                nearest = Some(Position {
                    session: view.session_key.clone(),
                    message,
                    offset: rect.top() - top,
                });
                if rect.bottom() > top {
                    break;
                }
            }
            let Some(mark) = nearest else { return };
            saved.insert(0, mark);
            saved.truncate(32);
        }
        super::super::storage::save_tab(POSITIONS, &saved);
    });
}

pub fn restoring_position(scope: &str) -> bool {
    VIEWPORTS.with(|slots| {
        slots
            .borrow()
            .get(scope)
            .is_some_and(|view| view.restoring.borrow().is_some())
    })
}
