#include "universal_connection_pool/c_api.h"

#include <stdio.h>
#include <stdlib.h>

static void* create_conn(void* user_data) {
    int* next_id = (int*)user_data;
    int* value = (int*)malloc(sizeof(int));
    if (value != NULL) {
        *value = (*next_id)++;
    }
    return value;
}

static void close_conn(void* connection, void* user_data) {
    (void)user_data;
    free(connection);
}

int main(void) {
    int next_id = 1;
    ucp_pool_options options;
    ucp_pool_options_init(&options);
    options.user_data = &next_id;
    options.create = create_conn;
    options.close = close_conn;
    options.max_size = 4;

    ucp_pool* pool = ucp_pool_create(&options);
    if (pool == NULL) {
        return 1;
    }

    ucp_connection* connection = NULL;
    if (ucp_borrow(pool, &connection, 100) != UCP_OK) {
        ucp_pool_destroy(pool);
        return 2;
    }

    int* value = (int*)ucp_connection_get(connection);
    printf("connection id: %d\n", value ? *value : -1);
    ucp_return(pool, connection);
    ucp_pool_destroy(pool);
    return 0;
}
