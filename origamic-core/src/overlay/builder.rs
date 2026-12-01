//! Builder for configuring and creating an [`OverlayContext`].
//!
//! [`OverlayContext`] is created after configuring a lower-layer [`Factory`],
//! network identifier, peer addresses, and other optional settings.
//!
//! [`Factory`]: crate::factory::Factory
//! [`OverlayContext`]: crate::overlay::context::OverlayContext

use std::{io, marker::PhantomData, sync::Arc};

use uuid::Uuid;

use crate::{
    builder::NetworkBuilder,
    discovery::PeerDiscovery,
    factory::Factory,
    id::OMNI_NETWORK_ID,
    overlay::{address::Keypair, context::OverlayContext},
};

/// Marker type indicating that the lower-layer factory has not been configured.
pub struct Filled;

/// Marker type indicating that the lower-layer factory has been configured.
pub struct Empty;

/// Builder for creating an [`OverlayContext`].
///
/// The builder uses the typestate pattern to ensure that a lower-layer factory
/// is configured before [`build`](Self::build) can be called.
///
/// A random network identifier and keypair are generated when they are not
/// explicitly provided. Lower-layer peers can be specified directly or learned
/// from an independent [`PeerDiscovery`] provider. Inbound connections are
/// disabled unless an advertised address is provided.
pub struct OverlayBuilder<F: Factory, LowerFactory> {
    network_id: Option<Uuid>,
    lower_factory: Option<Arc<F>>,
    lower_factory_state: PhantomData<LowerFactory>,
    keypair: Option<Keypair>,
    lower_peers: Vec<F::Address>,
    peer_discovery: Option<Arc<dyn PeerDiscovery<Address = F::Address>>>,
}

impl<F: Factory> Default for OverlayBuilder<F, Empty> {
    fn default() -> Self {
        Self::new()
    }
}

impl<F: Factory> OverlayBuilder<F, Empty> {
    /// Creates an empty builder.
    ///
    /// The lower-layer factory must be configured with
    /// [`lower_factory`](Self::lower_factory) before the overlay context can
    /// be built.
    pub fn new() -> Self {
        Self {
            network_id: None,
            lower_factory: None,
            lower_factory_state: PhantomData,
            keypair: None,
            lower_peers: Vec::new(),
            peer_discovery: None,
        }
    }
}

impl<F: Factory, LowerFactory> OverlayBuilder<F, LowerFactory> {
    /// Sets the UUID identifying the overlay network.
    ///
    /// Nodes must use the same network identifier to exchange messages within
    /// the same overlay network. When this method is not called, a random UUID
    /// is generated during [`build`](Self::build).
    pub fn network_id(mut self, network_id: Uuid) -> Self {
        self.network_id = Some(network_id);
        self
    }

    pub fn omni(mut self) -> Self {
        self.network_id = Some(OMNI_NETWORK_ID);
        self
    }

    /// Sets the keypair used to identify and sign messages from this node.
    ///
    /// When this method is not called, a new keypair is generated during
    /// [`build`](Self::build).
    pub fn keypair(mut self, keypair: Keypair) -> Self {
        self.keypair = Some(keypair);
        self
    }

    /// Sets initial lower-layer peers used to join the overlay network.
    ///
    /// These addresses are combined with addresses supplied by
    /// [`peer_discovery`](Self::peer_discovery).
    pub fn lower_peers(mut self, lower_peers: Vec<F::Address>) -> Self {
        self.lower_peers = lower_peers;
        self
    }

    /// Uses an independent source to seed and dynamically discover peers.
    ///
    /// The discovery address type must match the lower factory's address type.
    /// Discovered addresses are added to the peer table but remain distinct
    /// from the transport factory used to connect to them.
    pub fn peer_discovery(
        mut self,
        peer_discovery: Arc<dyn PeerDiscovery<Address = F::Address>>,
    ) -> Self {
        self.peer_discovery = Some(peer_discovery);
        self
    }
}

impl<F: Factory> OverlayBuilder<F, Empty> {
    /// Sets the lower-layer transport and enables building the overlay context.
    ///
    /// This method changes the builder state from [`Empty`] to [`Filled`].
    pub fn lower_factory(self, lower_factory: Arc<F>) -> OverlayBuilder<F, Filled> {
        OverlayBuilder {
            network_id: self.network_id,
            lower_factory: Some(lower_factory),
            lower_factory_state: PhantomData,
            keypair: self.keypair,
            lower_peers: self.lower_peers,
            peer_discovery: self.peer_discovery,
        }
    }
}

impl<F: Factory> OverlayBuilder<F, Filled> {
    /// Builds the configured [`OverlayContext`].
    ///
    /// A random network identifier and keypair are generated for values that
    /// were not explicitly configured. The lower-layer listener is started
    /// before this method returns.
    ///
    /// # Errors
    ///
    /// Returns an [`std::io::Error`] if the lower-layer listener fails to
    /// start.
    pub async fn build(self) -> std::io::Result<OverlayContext> {
        OverlayContext::try_new_with_discovery(
            self.network_id.unwrap_or_else(Uuid::new_v4),
            self.keypair.unwrap_or_else(Keypair::generate),
            self.lower_factory.unwrap(),
            self.lower_peers,
            self.peer_discovery,
        )
        .await
    }
}

pub trait OverlayBuilderExt<A: Factory + Send> {
    fn overlay<Fun>(
        self,
        fun: Fun,
    ) -> NetworkBuilder<impl Future<Output = io::Result<OverlayContext>> + Send>
    where
        Fun: FnOnce(OverlayBuilder<A, Empty>) -> OverlayBuilder<A, Empty> + Send;
}
pub trait OverlayBuilderWithPeerDiscoveryExt<A: Factory + Send> {
    fn overlay_discovery<Fun>(
        self,
        fun: Fun,
    ) -> NetworkBuilder<impl Future<Output = io::Result<OverlayContext>> + Send>
    where
        Fun: FnOnce(OverlayBuilder<A, Empty>) -> OverlayBuilder<A, Empty> + Send;
}

impl<A: Factory + Send, F: Future<Output = io::Result<A>> + Send> OverlayBuilderExt<A>
    for NetworkBuilder<F>
{
    /// Adds an overlay context above the current factory.
    ///
    /// The overlay context uses the configured lower factory from `builder`.
    fn overlay<Fun>(
        self,
        fun: Fun,
    ) -> NetworkBuilder<impl Future<Output = io::Result<OverlayContext>> + Send>
    where
        Fun: FnOnce(OverlayBuilder<A, Empty>) -> OverlayBuilder<A, Empty> + Send,
    {
        self.layer(async |lower| {
            fun(OverlayBuilder::new())
                .lower_factory(Arc::new(lower))
                .build()
                .await
        })
    }
}

impl<
    Addr: Send + Sync,
    A: Factory<Address = Addr> + PeerDiscovery<Address = Addr> + Send + Clone,
    F: Future<Output = io::Result<A>> + Send,
> OverlayBuilderWithPeerDiscoveryExt<A> for NetworkBuilder<F>
{
    /// Adds an overlay that discovers peers from the preceding overlay layer.
    ///
    /// The factory produced by the previous stage is used both as the new
    /// overlay's lower transport and as its [`PeerDiscovery`] provider. Known
    /// peers are added during initialization, and peers discovered later are
    /// added as updates arrive. The transport and discovery address types must
    /// match.
    ///
    /// This is useful when stacking overlays: the new layer can use peers
    /// already known to the lower [`OverlayContext`] without configuring them
    /// again in `builder`.
    ///
    /// # Errors
    ///
    /// The error from a previous builder stage or from creating the overlay
    /// context is propagated by [`build`](Self::build).
    fn overlay_discovery<Fun>(
        self,
        fun: Fun,
    ) -> NetworkBuilder<impl Future<Output = io::Result<OverlayContext>> + Send>
    where
        Fun: FnOnce(OverlayBuilder<A, Empty>) -> OverlayBuilder<A, Empty> + Send,
    {
        self.layer(async |lower| {
            fun(OverlayBuilder::new())
                .peer_discovery(Arc::new(lower.clone()))
                .lower_factory(Arc::new(lower))
                .build()
                .await
        })
    }
}
