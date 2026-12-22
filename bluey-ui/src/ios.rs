use objc2::rc::Retained;
use objc2::{define_class, ClassType, MainThreadMarker, MainThreadOnly};
use objc2_foundation::NSObjectProtocol;
use objc2_ui_kit::{
    UIApplication, UIResponder, UISceneDelegate, UIView, UIWindowScene, UIWindowSceneDelegate,
};
use winit::raw_window_handle::{HasWindowHandle, RawWindowHandle};

define_class!(
    /// UIKit only considers an app to have adopted the scene life cycle if it has a scene delegate.
    ///
    /// This has nothing to do because winit tracks the life cycle via `UIApplication`
    /// notifications, which are still posted for apps that use scenes.
    #[unsafe(super(UIResponder))]
    #[thread_kind = MainThreadOnly]
    #[name = "BlueyUISceneDelegate"]
    struct SceneDelegate;

    unsafe impl NSObjectProtocol for SceneDelegate {}
    unsafe impl UISceneDelegate for SceneDelegate {}
    unsafe impl UIWindowSceneDelegate for SceneDelegate {}
);

/// Register the scene delegate that Info.plist refers to by name.
///
/// This must be called before running the event loop.
pub fn register_scene_delegate() {
    let _ = SceneDelegate::class();
}

fn ui_view(window: &winit::window::Window) -> &UIView {
    MainThreadMarker::new().expect("iOS windows must be used from the main thread");

    match window.window_handle().map(|handle| handle.as_raw()) {
        // SAFETY: Winit gives us a valid UIView, which `window` keeps alive, and we're on the main
        // thread
        Ok(RawWindowHandle::UiKit(handle)) => unsafe { handle.ui_view.cast().as_ref() },
        _ => unreachable!("Winit always provides a UIKit handle on the main thread"),
    }
}

/// Attach the window to the application's scene.
///
/// UIKit requires apps built with the iOS 27 SDK to use the scene life cycle, which we opt in to
/// with [`SceneDelegate`] and `UIApplicationSceneManifest` in Info.plist. Winit 0.30 doesn't know about scenes, and UIKit
/// won't display a window that isn't associated with one.
///
/// Call this whenever the app becomes active, since UIKit can disconnect the scene of a
/// backgrounded app and connect a new one later.
pub fn attach_window_to_scene(window: &winit::window::Window) {
    let mtm = MainThreadMarker::new().expect("iOS windows must be used from the main thread");

    let Some(ui_window) = ui_view(window).window() else {
        tracing::error!("View has no UIWindow");
        return;
    };

    // The app doesn't support multiple scenes, so there's no more than one window scene
    let scene = UIApplication::sharedApplication(mtm)
        .connectedScenes()
        .iter()
        .find(|scene| scene.isKindOfClass(UIWindowScene::class()))
        // SAFETY: The class was just checked
        .map(|scene| unsafe { Retained::cast_unchecked::<UIWindowScene>(scene) });
    let Some(scene) = scene else {
        tracing::error!("No window scene is connected");
        return;
    };

    if ui_window.windowScene().as_ref() != Some(&scene) {
        ui_window.setWindowScene(Some(&scene));
        ui_window.makeKeyAndVisible();
    }
}
