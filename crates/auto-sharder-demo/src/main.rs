fn banner() -> &'static str {
    "auto-sharder demo scaffold; runtime integration arrives in later phases"
}

fn main() {
    println!("{}", banner());
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn banner_describes_scaffold() {
        assert!(banner().contains("auto-sharder"));
    }
}
