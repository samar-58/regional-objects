# Ubuntu 23.10 and later deny unprivileged user namespaces by default. This
# allows them for the native guest only. Change the path to match the install,
# save it as /etc/apparmor.d/regional-native-guest and run
# `sudo apparmor_parser -r /etc/apparmor.d/regional-native-guest`.
abi <abi/4.0>,
include <tunables/global>

profile regional-native-guest /opt/regional/bin/regional-native-guest flags=(unconfined) {
  userns,
}
