//! Handles for GATT objects
//!
//! CoreBluetooth doesn't expose attribute handles, so these are derived from the
//! UUIDs leading to an object. They include the peripheral because the dispatch
//! state keeps the objects of all peripherals together, and it's normal for
//! peripherals to have services and characteristics in common.

use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash, Hasher};

use uuid::Uuid;

use crate::{CharacteristicHandle, DescriptorHandle, ServiceHandle};

fn hash(path: impl Hash) -> u32 {
    let mut hasher = DefaultHasher::new();
    path.hash(&mut hasher);
    hasher.finish() as u32
}

pub fn service_handle_for(identifier: &str, service_uuid: Uuid) -> ServiceHandle {
    ServiceHandle(hash((identifier, service_uuid)))
}

pub fn characteristic_handle_for(
    identifier: &str, service_uuid: Uuid, characteristic_uuid: Uuid,
) -> CharacteristicHandle {
    CharacteristicHandle(hash((identifier, service_uuid, characteristic_uuid)))
}

pub fn descriptor_handle_for(
    identifier: &str, service_uuid: Uuid, characteristic_uuid: Uuid, descriptor_uuid: Uuid,
) -> DescriptorHandle {
    DescriptorHandle(hash((
        identifier,
        service_uuid,
        characteristic_uuid,
        descriptor_uuid,
    )))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn handles_are_distinct_between_peripherals_and_parents() {
        let [s1, s2, c1, c2, d] = [1, 2, 3, 4, 5].map(Uuid::from_u128);

        assert_eq!(service_handle_for("a", s1), service_handle_for("a", s1));
        assert_ne!(service_handle_for("a", s1), service_handle_for("b", s1));

        let characteristic = characteristic_handle_for("a", s1, c1);
        assert_ne!(characteristic, characteristic_handle_for("b", s1, c1));
        assert_ne!(characteristic, characteristic_handle_for("a", s2, c1));

        let descriptor = descriptor_handle_for("a", s1, c1, d);
        assert_ne!(descriptor, descriptor_handle_for("b", s1, c1, d));
        assert_ne!(descriptor, descriptor_handle_for("a", s1, c2, d));
    }
}
