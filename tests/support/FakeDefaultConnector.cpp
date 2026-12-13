// defaultConnector() for the offline test executables (link seam, see include/Connector.h).
//
// The application links src/Connector.cpp, whose defaultConnector() is the Binance connector.
// The offline test executables link this file instead, so anything that constructs a Book with
// its default constructor -- notably main.cpp's `Book bk = {};` in the CLI tests -- talks to a
// process-wide FakeConnector and never to the network.
#include "FakeDefaultConnector.h"

namespace clobtest {

FakeConnector& defaultFakeConnector() {
    // Intentionally never destroyed: a Book with static storage duration may outlive it otherwise.
    static FakeConnector* connector = new FakeConnector();
    return *connector;
}

}

MarketDataConnector& defaultConnector() { return clobtest::defaultFakeConnector(); }
