// Compare the public 0.12 parser API across the registry and the local trial.
macro_rules! parser_cases {
    ($module:ident, $library:ident) => {
        mod $module {
            use $library::inspector::SimpleState;
            use $library::prelude::*;

            pub fn observations(input: &str) -> (String, String, usize) {
                let words = text::ascii::ident::<_, extra::Err<Rich<char>>>()
                    .separated_by(just(','))
                    .at_least(1)
                    .collect::<Vec<_>>()
                    .parse(input);
                let mut state = SimpleState(0_usize);
                let counted = just::<_, _, extra::Full<Rich<char>, SimpleState<usize>, ()>>('x')
                    .map_with(|x, e| {
                        e.state().0 += 1;
                        x
                    })
                    .repeated()
                    .collect::<String>()
                    .parse_with_state(input, &mut state);
                (
                    format!("{:?}", words.into_output_errors()),
                    format!("{:?}", counted.into_output_errors()),
                    state.0,
                )
            }
        }
    };
}

parser_cases!(registry, old_parser);
parser_cases!(trial, new_parser);

fn main() {
    let cases = [
        "",
        "x",
        "xx",
        "xxx",
        "alpha",
        "alpha,beta",
        "alpha,",
        ",alpha",
        "a,,b",
        "x!",
        "1",
        "123,456",
        " x",
        "é",
        "x,é",
        "x\n",
        "x\0",
        "x,y,z",
    ];
    for input in cases {
        assert_eq!(registry::observations(input), trial::observations(input));
    }
    println!(
        "{} inputs matched for both grammars and the state counter",
        cases.len()
    );
}
