# capenv.sh: environment of the capacity microbench runs (sourced)
S=/home/jukebox/microservices-demo/mesh-bench/goal-20261120
export HELPERS=$S/helpers PYTHONPATH=/home/jukebox/microservices-demo/mesh-bench/overhead NO_PROFILE=1
RST=LINKERD2_PROXY_OUTBOUND_SERVER_HTTP2_MAX_PENDING_ACCEPT_RESET_STREAMS=100000
IRQ8=each:0,2,4,6,8,10,12,14
export START_ENV='SHARD_BASE=1 MAIN_CPUS=0 MOCK_CPUS=0' IRQ_CPUS=0 STRAWMAN_IRQ_CPUS=$IRQ8
S_REV="strawman: test/strawman-tcp 107f2805 = bench/all linkerd2-proxy a884efeb + TCP entrance (DMESH_TCP_LISTEN); linkerd2-proxy.strawman 2e10db49; W=15 pinned workers"
L_REV="stock Linkerd: linkerd2-proxy edge-26.8.4 (cr.l5d.io/linkerd/proxy:edge-26.8.4 arm64, md5 da080104), unmodified, CORES=16, unpinned"
D_REV="test/all-prs a777e23 (bench/all 3ba2e6b + PR #16 4653c00) + linkerd2-proxy 2291fa80; linkerd2-proxy.allpr; W=15, DMESH_DPA_MUX=64"
cap_env() {   # cap_env <step 1|2|3|0>: the env array of that step
    case $1 in
    1) CAP_ENV=(STRAWMAN_OB='~/DPUMesh-bench/ob-bench-l5dnode' "STRAWMAN_PROXY_ENV=CORES=16 $RST" STRAWMAN_RFS=0 "DPU_REV=$L_REV") ;;
    2) CAP_ENV=(STRAWMAN_OB='~/DPUMesh-bench/ob-bench-strawman' "STRAWMAN_PROXY_ENV=W=15 $RST" STRAWMAN_RFS=32768 "DPU_REV=$S_REV") ;;
    3) CAP_ENV=(DPU_OB='~/DPUMesh-ec/ob-bench-cp' "DPU_PROXY_ENV=W=15 DMESH_DPA_MUX=64 DMESH_BUSY_POLL=0 $RST" "DPU_REV=$D_REV"
               CAP_LIB=/home/jukebox/DPUMesh-allpr/build/lib) ;;
    *) CAP_ENV=() ;;
    esac
}
