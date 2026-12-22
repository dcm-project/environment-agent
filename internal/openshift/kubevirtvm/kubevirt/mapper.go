package kubevirt

import (
	"fmt"
	"strconv"
	"strings"

	k8sv1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	kubevirtv1 "kubevirt.io/api/core/v1"
	cdiv1 "kubevirt.io/containerized-data-importer-api/pkg/apis/core/v1beta1"

	types "github.com/dcm-project/environment-agent/api/vm/v1alpha1"
	"github.com/dcm-project/environment-agent/internal/openshift/kubevirtvm/constants"
)

const (
	osImageUbuntu       = "quay.io/containerdisks/ubuntu:latest"
	osImageCentosStream = "quay.io/containerdisks/centos-stream:latest"
	osImageFedora       = "quay.io/containerdisks/fedora:latest"
	osImageDebian       = "quay.io/containerdisks/debian:latest"
	osImageCirros       = "quay.io/kubevirt/cirros-container-disk-demo:latest"
)

var (
	osImages = map[string]string{
		"ubuntu":        osImageUbuntu,
		"centos":        osImageCentosStream,
		"centos-stream": osImageCentosStream,
		"fedora":        osImageFedora,
		"cirros":        osImageCirros,
		"debian":        osImageDebian,
	}
	defaultOSImage = osImageCirros
)

// Mapper handles conversion from VMSpec to KubeVirt VirtualMachine resources
type Mapper struct {
	namespace string
}

// NewMapper creates a new mapper instance
func NewMapper(namespace string) *Mapper {
	return &Mapper{
		namespace: namespace,
	}
}

// VMSpecToVirtualMachine converts a DCM VMSpec to a typed KubeVirt VirtualMachine
func (m *Mapper) VMSpecToVirtualMachine(vmSpec *types.VMSpec, vmID string) (*kubevirtv1.VirtualMachine, error) {
	volumes, dataVolumeTemplates, err := m.buildVolumes(vmSpec)
	if err != nil {
		return nil, err
	}

	runStrategy := kubevirtv1.RunStrategyAlways
	vm := &kubevirtv1.VirtualMachine{
		TypeMeta: metav1.TypeMeta{
			APIVersion: "kubevirt.io/v1",
			Kind:       "VirtualMachine",
		},
		ObjectMeta: metav1.ObjectMeta{
			GenerateName: "dcm-",
			Namespace:    m.namespace,
			Labels: map[string]string{
				constants.DCMLabelManagedBy:  constants.DCMManagedByValue,
				constants.DCMLabelInstanceID: vmID,
			},
		},
		Spec: kubevirtv1.VirtualMachineSpec{
			RunStrategy: &runStrategy,
			Template: &kubevirtv1.VirtualMachineInstanceTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{
					Labels: map[string]string{
						constants.DCMLabelManagedBy:  constants.DCMManagedByValue,
						constants.DCMLabelInstanceID: vmID,
					},
				},
				Spec: kubevirtv1.VirtualMachineInstanceSpec{
					Domain: kubevirtv1.DomainSpec{
						Devices:   m.buildDevices(vmSpec),
						Resources: m.buildResources(vmSpec),
						Machine: &kubevirtv1.Machine{
							Type: "q35",
						},
					},
					Networks: m.buildNetworks(),
					Volumes:  volumes,
				},
			},
			DataVolumeTemplates: dataVolumeTemplates,
		},
	}

	return vm, nil
}

// buildDevices creates the device specification
func (m *Mapper) buildDevices(vmSpec *types.VMSpec) kubevirtv1.Devices {
	return kubevirtv1.Devices{
		Disks:      m.buildDisks(vmSpec),
		Interfaces: m.buildInterfaces(),
	}
}

// buildResources creates the resource specification
func (m *Mapper) buildResources(vmSpec *types.VMSpec) kubevirtv1.ResourceRequirements {
	requests := k8sv1.ResourceList{
		k8sv1.ResourceCPU: resource.MustParse(fmt.Sprintf("%d", vmSpec.Vcpu.Count)),
	}

	if memorySize, err := m.parseMemorySize(vmSpec.Memory.Size); err == nil {
		requests[k8sv1.ResourceMemory] = resource.MustParse(memorySize)
	}

	return kubevirtv1.ResourceRequirements{
		Requests: requests,
	}
}

// buildDisks creates the disk specifications
func (m *Mapper) buildDisks(vmSpec *types.VMSpec) []kubevirtv1.Disk {
	var disks []kubevirtv1.Disk

	for i, disk := range vmSpec.Storage.Disks {
		d := kubevirtv1.Disk{
			Name: disk.Name,
			DiskDevice: kubevirtv1.DiskDevice{
				Disk: &kubevirtv1.DiskTarget{
					Bus: kubevirtv1.DiskBusVirtio,
				},
			},
		}

		// Set as boot disk if this is the first disk or named "boot"
		if i == 0 || disk.Name == "boot" {
			bootOrder := uint(1)
			d.BootOrder = &bootOrder
		}

		disks = append(disks, d)
	}

	// If no disks defined, create a default boot disk
	if len(disks) == 0 {
		bootOrder := uint(1)
		disks = append(disks, kubevirtv1.Disk{
			Name: "boot",
			DiskDevice: kubevirtv1.DiskDevice{
				Disk: &kubevirtv1.DiskTarget{
					Bus: kubevirtv1.DiskBusVirtio,
				},
			},
			BootOrder: &bootOrder,
		})
	}

	return disks
}

// buildVolumes creates volumes and boot DataVolume templates from the VM spec.
func (m *Mapper) buildVolumes(vmSpec *types.VMSpec) ([]kubevirtv1.Volume, []kubevirtv1.DataVolumeTemplateSpec, error) {
	var (
		volumes             []kubevirtv1.Volume
		dataVolumeTemplates []kubevirtv1.DataVolumeTemplateSpec
	)

	for i, disk := range vmSpec.Storage.Disks {
		capacity, err := parseDiskCapacity(disk)
		if err != nil {
			return nil, nil, err
		}

		if i == 0 || disk.Name == "boot" {
			image := m.getContainerDiskImage(vmSpec.GuestOs)
			dataVolumeTemplates = append(dataVolumeTemplates, bootDataVolumeTemplate(disk.Name, image, capacity))
			volumes = append(volumes, kubevirtv1.Volume{
				Name: disk.Name,
				VolumeSource: kubevirtv1.VolumeSource{
					DataVolume: &kubevirtv1.DataVolumeSource{Name: disk.Name},
				},
			})
			continue
		}

		volumes = append(volumes, kubevirtv1.Volume{
			Name: disk.Name,
			VolumeSource: kubevirtv1.VolumeSource{
				EmptyDisk: &kubevirtv1.EmptyDiskSource{Capacity: capacity},
			},
		})
	}

	// Keep the no-disk behavior unchanged; this request has no size to honor.
	if len(volumes) == 0 {
		volumes = append(volumes, kubevirtv1.Volume{
			Name: "boot",
			VolumeSource: kubevirtv1.VolumeSource{
				ContainerDisk: &kubevirtv1.ContainerDiskSource{
					Image: m.getContainerDiskImage(vmSpec.GuestOs),
				},
			},
		})
	}

	return volumes, dataVolumeTemplates, nil
}

func bootDataVolumeTemplate(name, image string, capacity resource.Quantity) kubevirtv1.DataVolumeTemplateSpec {
	registryURL := "docker://" + image
	return kubevirtv1.DataVolumeTemplateSpec{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec: cdiv1.DataVolumeSpec{
			Source: &cdiv1.DataVolumeSource{
				Registry: &cdiv1.DataVolumeSourceRegistry{URL: &registryURL},
			},
			Storage: &cdiv1.StorageSpec{
				Resources: k8sv1.VolumeResourceRequirements{
					Requests: k8sv1.ResourceList{k8sv1.ResourceStorage: capacity},
				},
			},
		},
	}
}

func parseDiskCapacity(disk types.Disk) (resource.Quantity, error) {
	value := disk.Capacity
	// The legacy VM API uses MB/GB/TB, while Kubernetes quantities use M/G/T.
	switch {
	case strings.HasSuffix(value, "MB"):
		value = strings.TrimSuffix(value, "MB") + "M"
	case strings.HasSuffix(value, "GB"):
		value = strings.TrimSuffix(value, "GB") + "G"
	case strings.HasSuffix(value, "TB"):
		value = strings.TrimSuffix(value, "TB") + "T"
	}
	capacity, err := resource.ParseQuantity(value)
	if err != nil {
		return resource.Quantity{}, fmt.Errorf("invalid capacity for disk %q: %w", disk.Name, err)
	}
	if capacity.Sign() <= 0 {
		return resource.Quantity{}, fmt.Errorf("invalid capacity for disk %q: capacity must be positive", disk.Name)
	}
	return capacity, nil
}

// buildNetworks creates the network specifications. Must include a network
// named "default" (pod network) when using masquerade in domain.devices.interfaces.
func (m *Mapper) buildNetworks() []kubevirtv1.Network {
	return []kubevirtv1.Network{
		{
			Name: "default",
			NetworkSource: kubevirtv1.NetworkSource{
				Pod: &kubevirtv1.PodNetwork{},
			},
		},
	}
}

// buildInterfaces creates the network interface specifications. Interface names
// must match network names; masquerade is only valid with the pod network.
func (m *Mapper) buildInterfaces() []kubevirtv1.Interface {
	return []kubevirtv1.Interface{
		{
			Name:  "default",
			Model: "virtio",
			InterfaceBindingMethod: kubevirtv1.InterfaceBindingMethod{
				Masquerade: &kubevirtv1.InterfaceMasquerade{},
			},
		},
	}
}

// getContainerDiskImage maps guest OS to container disk image
func (m *Mapper) getContainerDiskImage(guestOS types.GuestOS) string {
	guestOSType := strings.ToLower(guestOS.Type)
	guestOSImage, ok := osImages[guestOSType]
	if !ok {
		return defaultOSImage
	}
	return guestOSImage
}

// parseMemorySize converts memory size string to Kubernetes resource format
func (m *Mapper) parseMemorySize(sizeStr string) (string, error) {
	sizeStr = strings.TrimSpace(sizeStr)

	// First try to parse as a valid Kubernetes quantity
	if quantity, err := resource.ParseQuantity(sizeStr); err == nil {
		return quantity.String(), nil
	}

	// Handle common non-Kubernetes formats
	upperStr := strings.ToUpper(sizeStr)

	// Convert decimal GB to Gi
	if strings.HasSuffix(upperStr, "GB") {
		numStr := strings.TrimSuffix(upperStr, "GB")
		num, err := strconv.ParseFloat(numStr, 64)
		if err != nil {
			return "", fmt.Errorf("invalid GB value: %s", numStr)
		}
		giValue := num * 1000 * 1000 * 1000 / (1024 * 1024 * 1024)
		return resource.NewQuantity(int64(giValue*1024*1024*1024), resource.BinarySI).String(), nil
	}

	// Convert decimal MB to Mi
	if strings.HasSuffix(upperStr, "MB") {
		numStr := strings.TrimSuffix(upperStr, "MB")
		num, err := strconv.ParseFloat(numStr, 64)
		if err != nil {
			return "", fmt.Errorf("invalid MB value: %s", numStr)
		}
		miValue := num * 1000 * 1000 / (1024 * 1024)
		return resource.NewQuantity(int64(miValue*1024*1024), resource.BinarySI).String(), nil
	}

	// If just a number, assume Mi
	if num, err := strconv.ParseInt(sizeStr, 10, 64); err == nil {
		return resource.NewQuantity(num*1024*1024, resource.BinarySI).String(), nil
	}

	return "", fmt.Errorf("unable to parse memory size: %s", sizeStr)
}

// VirtualMachineToVMSpec converts a typed KubeVirt VirtualMachine back to DCM VMSpec format
func (m *Mapper) VirtualMachineToVMSpec(vm *kubevirtv1.VirtualMachine) (*types.VMSpec, error) {
	vmSpec := &types.VMSpec{}

	if vm.Spec.Template == nil {
		return vmSpec, nil
	}

	domain := vm.Spec.Template.Spec.Domain

	// Extract CPU information
	if cpuQty, ok := domain.Resources.Requests[k8sv1.ResourceCPU]; ok {
		if cpuCount, err := strconv.Atoi(cpuQty.String()); err == nil {
			vmSpec.Vcpu = types.Vcpu{Count: cpuCount}
		}
	}

	// Extract memory information
	if memQty, ok := domain.Resources.Requests[k8sv1.ResourceMemory]; ok {
		vmSpec.Memory = types.Memory{Size: memQty.String()}
	}

	vmSpec.GuestOs = types.GuestOS{Type: m.inferGuestOS(vm)}

	// Extract disk information
	var disks []types.Disk
	for _, d := range domain.Devices.Disks {
		disks = append(disks, types.Disk{Name: d.Name})
	}
	if len(disks) == 0 {
		disks = append(disks, types.Disk{Name: "boot"})
	}
	vmSpec.Storage = types.Storage{Disks: disks}

	return vmSpec, nil
}

func (m *Mapper) inferGuestOS(vm *kubevirtv1.VirtualMachine) string {
	for _, template := range vm.Spec.DataVolumeTemplates {
		registry := template.Spec.Source.Registry
		if registry != nil && registry.URL != nil {
			return m.inferGuestOSFromImage(strings.TrimPrefix(*registry.URL, "docker://"))
		}
	}
	if len(vm.Spec.Template.Spec.Volumes) == 0 {
		return "cirros"
	}
	if cd := vm.Spec.Template.Spec.Volumes[0].ContainerDisk; cd != nil {
		return m.inferGuestOSFromImage(cd.Image)
	}
	return "cirros"
}

// inferGuestOSFromImage tries to determine guest OS from container disk image
func (m *Mapper) inferGuestOSFromImage(image string) string {
	image = strings.ToLower(image)

	switch {
	case strings.Contains(image, "ubuntu"):
		return "ubuntu"
	case strings.Contains(image, "centos"):
		return "centos"
	case strings.Contains(image, "fedora"):
		return "fedora"
	case strings.Contains(image, "cirros"):
		return "cirros"
	default:
		return "cirros"
	}
}
