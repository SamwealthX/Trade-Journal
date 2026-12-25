// Stage 8 (S8.2): loaded by the generated service worker (see vite.pages.config.ts).
// ONE job: when the user taps a notification the journal showed (while it was open), bring the journal's window to the front.
// It answers no request, stores nothing, subscribes to no push service and talks to no server.
self.addEventListener("notificationclick", (event) => {
  event.notification.close();
  event.waitUntil(
    self.clients.matchAll({ type: "window", includeUncontrolled: true }).then((list) => {
      const scope = self.registration.scope;
      for (const c of list) {
        if (c.url.indexOf(scope) === 0 && "focus" in c) return c.focus();
      }
      return self.clients.openWindow ? self.clients.openWindow(scope) : undefined;
    }),
  );
});
