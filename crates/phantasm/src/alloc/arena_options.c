#include <mimalloc.h>

void phantasm_mimalloc_enable_numa_local_arenas(void) {
  mi_option_set_enabled_default(mi_option_arena_is_numa_local, true);
}

size_t phantasm_mimalloc_arena_reserve_size(void) {
  return mi_option_get_size(mi_option_arena_reserve);
}
