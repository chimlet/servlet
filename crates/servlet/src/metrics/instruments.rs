//! Native counters, gauges and histograms; only predeclared family members are exposed.
use super::{Counter, Family, Gauge, Histogram, Labels, MetricError, Registry};
use prometheus::{HistogramOpts, HistogramVec, IntCounterVec, IntGaugeVec, Opts};

impl Registry {
    /// Register one monotonically increasing native integer counter.
    pub fn counter(&self, name: &str, help: &str) -> Result<Counter, MetricError> {
        self.counter_family(name, help, &[Labels::default()])
            .map(|family| family.members[0].1.clone())
    }
    /// Register one native signed integer gauge.
    pub fn gauge(&self, name: &str, help: &str) -> Result<Gauge, MetricError> {
        self.gauge_family(name, help, &[Labels::default()])
            .map(|family| family.members[0].1.clone())
    }
    /// Register one native histogram with 1..=20 finite, strictly increasing bounds.
    pub fn histogram(
        &self,
        name: &str,
        help: &str,
        buckets: &[f64],
    ) -> Result<Histogram, MetricError> {
        self.histogram_family(name, help, buckets, &[Labels::default()])
            .map(|family| family.members[0].1.clone())
    }
    /// Register counters for an explicit finite list of label combinations.
    pub fn counter_family(
        &self,
        name: &str,
        help: &str,
        labels: &[Labels],
    ) -> Result<Family<Counter>, MetricError> {
        self.install(name, help, labels, None, |names| {
            IntCounterVec::new(Opts::new(name, help), names)
        })
    }
    /// Register gauges for an explicit finite list of label combinations.
    pub fn gauge_family(
        &self,
        name: &str,
        help: &str,
        labels: &[Labels],
    ) -> Result<Family<Gauge>, MetricError> {
        self.install(name, help, labels, None, |names| {
            IntGaugeVec::new(Opts::new(name, help), names)
        })
    }
    /// Register histograms for approved labels; bucket series count toward the app's cap.
    pub fn histogram_family(
        &self,
        name: &str,
        help: &str,
        buckets: &[f64],
        labels: &[Labels],
    ) -> Result<Family<Histogram>, MetricError> {
        super::validation::buckets(buckets)?;
        self.install(name, help, labels, Some(buckets.len()), |names| {
            HistogramVec::new(
                HistogramOpts::new(name, help).buckets(buckets.to_vec()),
                names,
            )
        })
    }
}
