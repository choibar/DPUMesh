#!/bin/bash
# On the host: builds the probe here and, with its DPA kernel, on the DPU.
set -euo pipefail
source "$(dirname "$0")/../common/rig.sh"
here=$BENCH/tab3-dpa-cost/probe
mkdir -p "$ROOT/build/tab3"
gcc -O2 -DDOCA_ALLOW_EXPERIMENTAL_API -I"$here" $(pkg-config --cflags doca-comch doca-common) "$here/rp_host.c" \
    -o "$ROOT/build/tab3/rp_host" $(pkg-config --libs doca-comch doca-common)
rsync -a "$here/" "$DPU:$DPU_DIR/tab3/"
printf "#!/bin/bash\ncd \"\$(dirname \"\$0\")\"; exec ./rp_dpu $DPU_DEV $DPU_REP\n" | ssh "$DPU" "cat > $DPU_DIR/tab3/run-dpu; chmod +x $DPU_DIR/tab3/run-dpu"
ssh "$DPU" "cd $DPU_DIR/tab3 && bash -euc '
    doca=/opt/mellanox/doca libraries=\$(pkg-config --variable=libdir doca-dpa)
    \$doca/tools/dpacc rp_kernel.c -o rp_kernel.a -mcpu=nv-dpa-bf3 -hostcc=gcc --app-name=rp_app -flto -I\$doca/include -I. \
        -hostcc-options=\"-Wno-deprecated-declarations -DFLEXIO_ALLOW_EXPERIMENTAL_API -fPIC\" \
        --devicecc-options=\"-Wno-deprecated-declarations -DFLEXIO_DEV_ALLOW_EXPERIMENTAL_API -DDOCA_ALLOW_EXPERIMENTAL_API -O2\" \
        -device-libs=\"-L\$libraries -ldoca_dpa_dev -ldoca_dpa_dev_comm\"
    gcc -O2 -DDOCA_ALLOW_EXPERIMENTAL_API -I. \$(pkg-config --cflags doca-comch doca-dpa doca-dma doca-common) rp_dpu.c rp_kernel.a -o rp_dpu \
        \$(pkg-config --libs doca-comch doca-dpa doca-dma doca-common) -L/opt/mellanox/flexio/lib -Wl,-rpath,/opt/mellanox/flexio/lib -lflexio'"
