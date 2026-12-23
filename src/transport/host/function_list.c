/*
 * dpumesh-functions: list the host's DOCA devices as "<ibdev> <type> <vhca>"
 * lines (type pf, vf or sf). The vhca id is the one name of a host function
 * that the DPU reads the same on the function's representor; the node's DRA
 * driver publishes it with each SF so the controller's function= binding and
 * the DPU's control endpoint agree on which function a Pod holds.
 */
#include <stdio.h>

#include <doca_dev.h>
#include <doca_error.h>

int main(void)
{
    struct doca_devinfo **list;
    uint32_t count = 0;

    if (doca_devinfo_create_list(&list, &count) != DOCA_SUCCESS) {
        fprintf(stderr, "dpumesh-functions: no DOCA devices\n");
        return 1;
    }
    for (uint32_t i = 0; i < count; i++) {
        char ibdev[DOCA_DEVINFO_IBDEV_NAME_SIZE] = "";
        enum doca_pci_func_type type;
        uint16_t vhca;

        if (doca_devinfo_get_ibdev_name(list[i], ibdev, sizeof(ibdev)) != DOCA_SUCCESS ||
            doca_devinfo_get_pci_func_type(list[i], &type) != DOCA_SUCCESS ||
            doca_devinfo_get_vhca_id(list[i], &vhca) != DOCA_SUCCESS)
            continue;
        printf("%s %s %u\n", ibdev,
               type == DOCA_PCI_FUNC_TYPE_SF   ? "sf"
               : type == DOCA_PCI_FUNC_TYPE_VF ? "vf"
                                               : "pf",
               vhca);
    }
    doca_devinfo_destroy_list(list);
    return 0;
}
