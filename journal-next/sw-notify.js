// Loaded by the generated service worker (see vite.pages.config.ts). Two jobs, and nothing else:
//  1. Stage 8 (S8.2): when the user taps a notification, bring the journal's window to the front.
//  2. Stage 9 (S9.4): when a push arrives (closed-app alerts from the live sync relay), show the notification it carries: title, text, and a tag per
//     account + kind so a repeat replaces the earlier one. The same rule as pushShown in src/lib/journal/live/push.ts (tests/s9.live.test.ts runs
//     this file against it).
// It answers no request (there is no fetch handler here), stores nothing, and talks to no server.
self.addEventListener("push", (event) => {
  let d = {};
  try {
    d = event.data ? event.data.json() : {};
  } catch (e) {
    d = {};
  }
  if (!d || typeof d !== "object") d = {};
  const scope = self.registration.scope;
  const title = typeof d.title === "string" && d.title ? d.title.slice(0, 120) : "Trade Journal";
  const body = typeof d.body === "string" ? d.body.slice(0, 300) : "";
  const tag = typeof d.tag === "string" && d.tag ? d.tag.slice(0, 120) : "tjn1:alert";
  event.waitUntil(
    self.registration.showNotification(title, {
      body: body,
      tag: tag,
      icon: scope + "icons/icon-192.png",
      badge: scope + "icons/icon-192.png",
      renotify: true,
    }),
  );
});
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
