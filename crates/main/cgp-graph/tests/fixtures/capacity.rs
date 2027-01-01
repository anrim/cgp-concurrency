// Zero-sized CGP tags keep the capacity checks independent of handlers.
use cgp::field::traits::AppendProduct;
use cgp::field::types::Index as N;
use cgp::prelude::*;

pub type Nodes = Product![
    N<0>,
    N<1>,
    N<2>,
    N<3>,
    N<4>,
    N<5>,
    N<6>,
    N<7>,
    N<8>,
    N<9>,
    N<10>,
    N<11>,
    N<12>,
    N<13>,
    N<14>,
    N<15>,
];

pub type Edges = Product![
    (N<0>, N<1>),
    (N<1>, N<2>),
    (N<2>, N<3>),
    (N<3>, N<4>),
    (N<4>, N<5>),
    (N<5>, N<6>),
    (N<6>, N<7>),
    (N<7>, N<8>),
    (N<8>, N<9>),
    (N<9>, N<10>),
    (N<10>, N<11>),
    (N<11>, N<12>),
    (N<12>, N<13>),
    (N<13>, N<14>),
    (N<14>, N<15>),
    (N<0>, N<15>),
];

pub type ExtraNode = <Nodes as AppendProduct<N<16>>>::Output;
pub type ExtraEdge = <Edges as AppendProduct<(N<0>, N<2>)>>::Output;
