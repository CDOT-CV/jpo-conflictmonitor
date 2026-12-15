package us.dot.its.jpo.conflictmonitor.monitor.serialization.deserialization;

import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Records whether {@link Target}'s static initializer ran, to prove a rejected config type is never loaded.
 * The flag lives on this outer class because reading it from {@code Target} would initialize {@code Target}.
 */
public class GadgetProbe {

    public static final AtomicBoolean INITIALIZED = new AtomicBoolean(false);

    public static class Target {
        static {
            INITIALIZED.set(true);
        }
    }
}
