Vagrant.configure("2") do |config|
  config.vm.box = "ubuntu/focal64"

  # Node 1
  config.vm.define "cass1" do |node|
    node.vm.hostname = "cass1"
    node.vm.network "private_network", ip: "192.168.56.101"

    node.vm.provider "virtualbox" do |vb|
      vb.name = "cass1"
      vb.memory = 2048
      vb.cpus = 1
    end

    # require VAGRANT_EXPERIMENTAL="disks"
    node.vm.disk :disk, size: "1GB", name: "cass1-extra-disk"
  end

  # Node 2
  config.vm.define "cass2" do |node|
    node.vm.hostname = "cass2"
    node.vm.network "private_network", ip: "192.168.56.102"

    node.vm.provider "virtualbox" do |vb|
      vb.name = "cass2"
      vb.memory = 2048
      vb.cpus = 1
    end

    # require VAGRANT_EXPERIMENTAL="disks"
    node.vm.disk :disk, size: "1GB", name: "cass2-extra-disk"
  end
end