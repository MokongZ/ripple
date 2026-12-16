package com.ripple;

import java.util.function.IntSupplier;

public interface MysqlCoordination {
    void signal();

    AutoCloseable listen(Runnable wake);

    int purge(IntSupplier cleanup);
}
