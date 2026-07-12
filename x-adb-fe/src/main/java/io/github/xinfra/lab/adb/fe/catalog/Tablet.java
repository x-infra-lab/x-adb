package io.github.xinfra.lab.adb.fe.catalog;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

public class Tablet {

    private final long tabletId;
    private final List<Replica> replicas;

    public Tablet(long tabletId) {
        this.tabletId = tabletId;
        this.replicas = new ArrayList<>();
    }

    public long getTabletId() { return tabletId; }

    public List<Replica> getReplicas() {
        return Collections.unmodifiableList(replicas);
    }

    public void addReplica(Replica replica) {
        replicas.add(replica);
    }

    public boolean removeReplica(Replica replica) {
        return replicas.remove(replica);
    }

    public boolean removeReplicaById(long replicaId) {
        return replicas.removeIf(r -> r.getReplicaId() == replicaId);
    }

    public Replica getPrimaryReplica() {
        for (Replica r : replicas) {
            if (r.getState() == Replica.State.NORMAL) return r;
        }
        return replicas.isEmpty() ? null : replicas.get(0);
    }

    public Replica selectReadReplica(java.util.function.Function<Long, Backend> backendLookup) {
        Replica best = null;
        long bestVersion = -1;
        for (Replica r : replicas) {
            if (r.getState() != Replica.State.NORMAL) continue;
            Backend be = backendLookup.apply(r.getBackendId());
            if (be == null || !be.isAlive()) continue;
            if (r.getVersion() > bestVersion) {
                bestVersion = r.getVersion();
                best = r;
            }
        }
        return best != null ? best : getPrimaryReplica();
    }
}
