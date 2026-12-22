package kubevirt_test

import (
	"fmt"
	"testing"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	k8sv1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	kubevirtv1 "kubevirt.io/api/core/v1"

	"github.com/dcm-project/environment-agent/api/vm/v1alpha1"
	"github.com/dcm-project/environment-agent/internal/openshift/kubevirtvm/kubevirt"
)

func TestMapper(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "Mapper Suite")
}

var _ = Describe("Mapper", func() {
	var mapper *kubevirt.Mapper

	BeforeEach(func() {
		mapper = kubevirt.NewMapper("default")
	})

	Describe("VMSpecToVirtualMachine", func() {
		It("should convert a basic VMSpec to VirtualMachine without errors", func() {
			vmSpec := &v1alpha1.VMSpec{
				ServiceType: v1alpha1.Vm,
				Metadata: v1alpha1.ServiceMetadata{
					Name: "test-vm",
				},
				GuestOs: v1alpha1.GuestOS{
					Type: "ubuntu",
				},
				Vcpu: v1alpha1.Vcpu{
					Count: 2,
				},
				Memory: v1alpha1.Memory{
					Size: "2Gi",
				},
				Storage: v1alpha1.Storage{
					Disks: []v1alpha1.Disk{
						{
							Name:     "boot",
							Capacity: "10GB",
						},
					},
				},
			}

			vm, err := mapper.VMSpecToVirtualMachine(vmSpec, "00000000-0000-0000-0000-000000000001")

			Expect(err).NotTo(HaveOccurred())
			Expect(vm).NotTo(BeNil())

			// Check basic metadata
			Expect(vm.GenerateName).To(Equal("dcm-"))
			Expect(vm.Namespace).To(Equal("default"))
			Expect(vm.TypeMeta.APIVersion).To(Equal("kubevirt.io/v1"))
			Expect(vm.TypeMeta.Kind).To(Equal("VirtualMachine"))
		})

		It("should handle empty storage with a default boot container disk", func() {
			vmSpec := &v1alpha1.VMSpec{
				ServiceType: v1alpha1.Vm,
				Metadata: v1alpha1.ServiceMetadata{
					Name: "minimal-vm",
				},
				GuestOs: v1alpha1.GuestOS{
					Type: "cirros",
				},
				Vcpu: v1alpha1.Vcpu{
					Count: 1,
				},
				Memory: v1alpha1.Memory{
					Size: "1Gi",
				},
				Storage: v1alpha1.Storage{
					Disks: []v1alpha1.Disk{},
				},
			}

			vm, err := mapper.VMSpecToVirtualMachine(vmSpec, "00000000-0000-0000-0000-000000000002")

			Expect(err).NotTo(HaveOccurred())
			Expect(vm).NotTo(BeNil())
			Expect(vm.Spec.DataVolumeTemplates).To(BeEmpty())
			Expect(vm.Spec.Template.Spec.Volumes).To(HaveLen(1))
			Expect(vm.Spec.Template.Spec.Volumes[0].Name).To(Equal("boot"))
			Expect(vm.Spec.Template.Spec.Volumes[0].ContainerDisk).NotTo(BeNil())
			Expect(vm.Spec.Template.Spec.Volumes[0].ContainerDisk.Image).To(Equal("quay.io/kubevirt/cirros-container-disk-demo:latest"))
		})

		It("should create a registry-backed DataVolume with the exact explicit boot disk capacity", func() {
			vmSpec := &v1alpha1.VMSpec{
				ServiceType: v1alpha1.Vm,
				Metadata: v1alpha1.ServiceMetadata{
					Name: "boot-sized-vm",
				},
				GuestOs: v1alpha1.GuestOS{
					Type: "ubuntu",
				},
				Vcpu: v1alpha1.Vcpu{
					Count: 2,
				},
				Memory: v1alpha1.Memory{
					Size: "2Gi",
				},
				Storage: v1alpha1.Storage{
					Disks: []v1alpha1.Disk{
						{
							Name:     "boot",
							Capacity: "50GB",
						},
					},
				},
			}

			vm, err := mapper.VMSpecToVirtualMachine(vmSpec, "00000000-0000-0000-0000-000000000004")

			Expect(err).NotTo(HaveOccurred())
			Expect(vm).NotTo(BeNil())
			Expect(vm.Spec.DataVolumeTemplates).To(HaveLen(1))

			template := vm.Spec.DataVolumeTemplates[0]
			Expect(template.Name).To(Equal("boot"))
			Expect(template.Spec.Source).NotTo(BeNil())
			Expect(template.Spec.Source.Registry).NotTo(BeNil())
			Expect(*template.Spec.Source.Registry.URL).To(Equal("docker://quay.io/containerdisks/ubuntu:latest"))
			Expect(template.Spec.Storage).NotTo(BeNil())
			Expect(template.Spec.Storage.Resources.Requests).To(HaveKey(k8sv1.ResourceStorage))
			Expect(*template.Spec.Storage.Resources.Requests.Storage()).To(Equal(resource.MustParse("50G")))

			Expect(vm.Spec.Template.Spec.Volumes).To(HaveLen(1))
			Expect(vm.Spec.Template.Spec.Volumes[0].Name).To(Equal("boot"))
			Expect(vm.Spec.Template.Spec.Volumes[0].DataVolume).NotTo(BeNil())
			Expect(vm.Spec.Template.Spec.Volumes[0].DataVolume.Name).To(Equal("boot"))
			Expect(vm.Spec.Template.Spec.Volumes[0].ContainerDisk).To(BeNil())
			Expect(vm.Spec.Template.Spec.Volumes[0].EmptyDisk).To(BeNil())
		})

		It("should create an EmptyDisk with the exact explicit non-boot disk capacity", func() {
			vmSpec := &v1alpha1.VMSpec{
				ServiceType: v1alpha1.Vm,
				Metadata: v1alpha1.ServiceMetadata{
					Name: "data-sized-vm",
				},
				GuestOs: v1alpha1.GuestOS{
					Type: "ubuntu",
				},
				Vcpu: v1alpha1.Vcpu{
					Count: 2,
				},
				Memory: v1alpha1.Memory{
					Size: "2Gi",
				},
				Storage: v1alpha1.Storage{
					Disks: []v1alpha1.Disk{
						{
							Name:     "boot",
							Capacity: "10GB",
						},
						{
							Name:     "data",
							Capacity: "25GB",
						},
					},
				},
			}

			vm, err := mapper.VMSpecToVirtualMachine(vmSpec, "00000000-0000-0000-0000-000000000005")

			Expect(err).NotTo(HaveOccurred())
			Expect(vm).NotTo(BeNil())
			Expect(vm.Spec.Template.Spec.Volumes).To(HaveLen(2))
			Expect(vm.Spec.Template.Spec.Volumes[1].Name).To(Equal("data"))
			Expect(vm.Spec.Template.Spec.Volumes[1].EmptyDisk).NotTo(BeNil())
			Expect(vm.Spec.Template.Spec.Volumes[1].EmptyDisk.Capacity).To(Equal(resource.MustParse("25G")))
		})

		It("should reject an invalid explicit disk capacity with a clear error", func() {
			vmSpec := &v1alpha1.VMSpec{
				ServiceType: v1alpha1.Vm,
				Metadata: v1alpha1.ServiceMetadata{
					Name: "invalid-disk-size-vm",
				},
				GuestOs: v1alpha1.GuestOS{
					Type: "ubuntu",
				},
				Vcpu: v1alpha1.Vcpu{
					Count: 2,
				},
				Memory: v1alpha1.Memory{
					Size: "2Gi",
				},
				Storage: v1alpha1.Storage{
					Disks: []v1alpha1.Disk{
						{
							Name:     "boot",
							Capacity: "not-a-size",
						},
					},
				},
			}

			vm, err := mapper.VMSpecToVirtualMachine(vmSpec, "00000000-0000-0000-0000-000000000006")

			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring(`invalid capacity for disk "boot"`))
			Expect(vm).To(BeNil())
		})
	})

	Describe("VirtualMachineToVMSpec", func() {
		It("should convert a VirtualMachine back to VMSpec with correct CPU, memory, guest OS and disks", func() {
			vmSpec := &v1alpha1.VMSpec{
				ServiceType: v1alpha1.Vm,
				Metadata: v1alpha1.ServiceMetadata{
					Name: "roundtrip-vm",
				},
				GuestOs: v1alpha1.GuestOS{
					Type: "ubuntu",
				},
				Vcpu: v1alpha1.Vcpu{
					Count: 4,
				},
				Memory: v1alpha1.Memory{
					Size: "4Gi",
				},
				Storage: v1alpha1.Storage{
					Disks: []v1alpha1.Disk{
						{Name: "boot", Capacity: "20Gi"},
						{Name: "data", Capacity: "10Gi"},
					},
				},
			}

			vm, err := mapper.VMSpecToVirtualMachine(vmSpec, "00000000-0000-0000-0000-000000000003")
			Expect(err).NotTo(HaveOccurred())
			Expect(vm).NotTo(BeNil())

			back, err := mapper.VirtualMachineToVMSpec(vm)
			Expect(err).NotTo(HaveOccurred())
			Expect(back).NotTo(BeNil())

			Expect(back.Vcpu.Count).To(Equal(4))
			Expect(back.Memory.Size).To(Equal("4Gi"))
			Expect(back.GuestOs.Type).To(Equal("ubuntu"))
			Expect(back.Storage.Disks).To(HaveLen(2))
			Expect(back.Storage.Disks[0].Name).To(Equal("boot"))
			Expect(back.Storage.Disks[1].Name).To(Equal("data"))
		})

		It("should infer guest OS from container disk image", func() {
			vm := kubevirtVMWithContainerDisk("quay.io/kubevirt/fedora-container-disk-demo:latest", 2, "2Gi")

			back, err := mapper.VirtualMachineToVMSpec(vm)
			Expect(err).NotTo(HaveOccurred())
			Expect(back).NotTo(BeNil())
			Expect(back.GuestOs.Type).To(Equal("fedora"))
			Expect(back.Vcpu.Count).To(Equal(2))
			Expect(back.Memory.Size).To(Equal("2Gi"))
		})

		It("should default to cirros and boot disk when VM has minimal or no domain data", func() {
			vm := kubevirtVMWithContainerDisk("quay.io/something/unknown:latest", 1, "1Gi")

			back, err := mapper.VirtualMachineToVMSpec(vm)
			Expect(err).NotTo(HaveOccurred())
			Expect(back).NotTo(BeNil())
			Expect(back.GuestOs.Type).To(Equal("cirros"))
			Expect(back.Storage.Disks).NotTo(BeEmpty())
			Expect(back.Storage.Disks[0].Name).To(Equal("boot"))
		})
	})
})

// kubevirtVMWithContainerDisk builds a typed VirtualMachine with the given container disk image, CPU count and memory.
func kubevirtVMWithContainerDisk(containerImage string, cpuCount int, memorySize string) *kubevirtv1.VirtualMachine {
	if cpuCount == 0 {
		cpuCount = 1
	}
	bootOrder := uint(1)
	running := true

	return &kubevirtv1.VirtualMachine{
		TypeMeta: metav1.TypeMeta{
			APIVersion: "kubevirt.io/v1",
			Kind:       "VirtualMachine",
		},
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-vm",
			Namespace: "default",
		},
		Spec: kubevirtv1.VirtualMachineSpec{
			Running: &running,
			Template: &kubevirtv1.VirtualMachineInstanceTemplateSpec{
				Spec: kubevirtv1.VirtualMachineInstanceSpec{
					Domain: kubevirtv1.DomainSpec{
						Resources: kubevirtv1.ResourceRequirements{
							Requests: k8sv1.ResourceList{
								k8sv1.ResourceCPU:    resource.MustParse(fmt.Sprintf("%d", cpuCount)),
								k8sv1.ResourceMemory: resource.MustParse(memorySize),
							},
						},
						Devices: kubevirtv1.Devices{
							Disks: []kubevirtv1.Disk{
								{
									Name: "boot",
									DiskDevice: kubevirtv1.DiskDevice{
										Disk: &kubevirtv1.DiskTarget{
											Bus: kubevirtv1.DiskBusVirtio,
										},
									},
									BootOrder: &bootOrder,
								},
							},
						},
					},
					Volumes: []kubevirtv1.Volume{
						{
							Name: "boot",
							VolumeSource: kubevirtv1.VolumeSource{
								ContainerDisk: &kubevirtv1.ContainerDiskSource{
									Image: containerImage,
								},
							},
						},
					},
				},
			},
		},
	}
}
