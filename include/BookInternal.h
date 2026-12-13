#pragma once
// Internal helpers of Book.cpp, exposed only so they can be unit tested.
// Not part of Book's public interface.
#include "Book.h"
#include <cstdint>
#include <optional>
#include <string>

namespace book_internal {

    // Drops the events that cannot be applied (other or missing symbol, missing or invalid
    // update IDs, missing bids/asks, already covered by lastCheckedID) and checks that the rest
    // continue lastCheckedID without a gap. False on a gap; the batch then keeps the events
    // from the gap on.
    bool checkEvents(Batch& eventsBatch, std::int64_t lastCheckedID, std::string symbol);

    // Sets each [price, quantity] level in tree; a zero quantity removes the level.
    // Throws on a malformed level, a non-positive price or a negative quantity.
    // Defined in Book.cpp, instantiated for BidTree and AskTree.
    void updateTree(auto& tree, const std::optional<Levels>& updates);

}
