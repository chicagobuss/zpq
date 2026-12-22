/* Start every function on a 64-byte cache line in optimized Linux CLI and libzpq builds so
   unrelated code-size changes do not move hot loops onto worse fetch or uop-cache addresses. */
SECTIONS { .text : SUBALIGN(64) { *(.text .text.*) } } INSERT AFTER .rodata;
