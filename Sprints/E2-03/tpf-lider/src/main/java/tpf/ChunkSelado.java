package tpf;

/** O que a replicação precisa de saber de um chunk acabado de selar. {@code tamanho} é o do {@code .bin}. */
record ChunkSelado(String chunkId, long lsnDe, long lsnAte, long tamanho) {
}
