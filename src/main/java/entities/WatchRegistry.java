package entities;

import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Shared index "key -> connections watching it", used for WATCH-based optimistic locking.
 *
 * Only watched keys have entries, so the common case (nobody watching) costs one isEmpty()
 * check per write and no memory. All mutations of an entry go through ConcurrentHashMap
 * compute*(), which is atomic per key, so an empty set can't be removed while another thread adds to it.
 */
public final class WatchRegistry {
    private final ConcurrentHashMap<String, Set<ClientSession>> watchers = new ConcurrentHashMap<>();

    /** WATCH: remember that `session` watches `key`. Watching the same key twice is a no-op. */
    public void watch(ClientSession session, String key) {
        if (!session.addWatchedKey(key)) return;
        watchers.compute(key, (k, set) -> {
            Set<ClientSession> sessions = set != null ? set : ConcurrentHashMap.newKeySet();
            sessions.add(session);
            return sessions;
        });
    }

    /** Called around every write: flags each session watching `key` as dirty. O(watchers of key). */
    public void touch(String key) {
        if (watchers.isEmpty()) return;               // fast path: nobody is watching anything
        Set<ClientSession> sessions = watchers.get(key);
        if (sessions != null) {
            for (ClientSession s : sessions) s.markDirty();
        }
    }

    /** EXEC/DISCARD/disconnect: stop watching everything and reset the dirty flag. */
    public void unwatchAll(ClientSession session) {
        for (String key : session.watchedKeys()) {
            watchers.computeIfPresent(key, (k, set) -> {
                set.remove(session);
                return set.isEmpty() ? null : set;    // returning null removes the entry (no leak)
            });
        }
        session.clearWatch();
    }
}
