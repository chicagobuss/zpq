// dyld copies the TLS template to a 16-byte boundary. Zig's Mach-O linker aligns
// __thread_bss in the image but computes offsets from __thread_data, which can
// start eight bytes earlier (ziglang/zig#31461). Keep a nonzero initializer in
// the first section even under dead stripping so its base has the same alignment.
_Alignas(16) static _Thread_local unsigned char template_base __attribute__((used)) = 1;
