---
layout: default
title: Sulfasalazine
parent: Model Prediction Only (L5)
nav_order: 432
evidence_level: L5
indication_count: 8
last_modified_at: 2026-11-24
monitor_inn: "SULFASALAZINE"
predicted_indications: ["brachydactyly-syndactyly syndrome", "colobomatous microphthalmia-rhizomelic dysplasia syndrome", "congenital hypotrichosis with juvenile macular dystrophy", "osteoarthritis", "WHIM syndrome", "acromesomelic dysplasia, Hunter-Thompson type", "brachyolmia-amelogenesis imperfecta syndrome", "myosclerosis"]
description: "Sulfasalazine: predicted new indication Top-ranked: brachydactyly-syndactyly syndrome . Best-supported: osteoarthritis (brachydactyly-syndactyly syndrome) (evidence level L5). Approved use: Not recor…"
---

# Sulfasalazine
{: .fs-9 }

Evidence Level: **L5** | Predicted Indications: **8** 
{: .fs-6 .fw-300 }

---

## Table of Contents
{: .no_toc .text-delta }

1. TOC
{:toc}

---

<div id="pharmacist" markdown="1">

## Pharmacist Assessment Report

</div>

## Sulfasalazine: Top-ranked: brachydactyly-syndactyly syndrome (no evidence). Best-supported: osteoarthritis (brachydactyly-syndactyly syndrome)
{: .text-alpha }

## One-Sentence Summary

Sulfasalazine is an anti-inflammatory drug originally used for rheumatoid arthritis, ulcerative colitis and related inflammatory bowel and joint diseases.
The TxGNN model's top-ranked prediction is **brachydactyly-syndactyly syndrome**, which has no supporting evidence. The best-supported predicted indication is **osteoarthritis** (ranked 5th), backed by **0 clinical trials** and preclinical literature only (in vitro and animal studies).

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | Top-ranked: brachydactyly-syndactyly syndrome (no evidence). Best-supported: osteoarthritis (brachydactyly-syndactyly syndrome) |
| TxGNN Prediction Score | 0.9994 |
| Evidence Level | L5 for the top-ranked prediction; L4 for osteoarthritis |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (2 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 2 |
| Recommended Decision | Hold (top-ranked prediction); osteoarthritis is a research question |

## Why is This Prediction Reasonable?

According to the Clinical Pharmacology section of the US FDA-approved prescribing information for sulfasalazine: "The mode of action of sulfasalazine (SSZ) or its metabolites, 5-aminosalicylic acid (5-ASA) and sulfapyridine (SP), may be related to the anti-inflammatory and/or immunomodulatory properties that have been observed in animal and in vitro models, to its affinity for connective tissue, and/or to the relatively high concentration it reaches in serous fluids, the liver and intestinal walls, as demonstrated in autoradiographic studies in animals. In ulcerative colitis, clinical studies utilizing rectal administration of SSZ, SP and 5-ASA have indicated that the major therapeutic action may reside in the 5-ASA moiety." ([DailyMed: Azulfidine En-Tabs (sulfasalazine) prescribing information, Pfizer Laboratories Div Pfizer Inc](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=b9ef541a-93c8-4428-ba45-398aa0b327d1), label version 2026-10-27; accessed 2026-11-19.) Based on the known pharmacology described there, sulfasalazine acts through NF-kB inhibition, folate pathway antagonism and inhibition of the cystine/glutamate antiporter (system xc-). Its efficacy in inflammatory joint and bowel disease is established, so a mechanistic fit with inflammatory joint conditions is plausible.

**Top-ranked predictions:** The highest-scoring predictions are mostly rare congenital or developmental syndromes. Examples are brachydactyly-syndactyly syndrome, colobomatous microphthalmia-rhizomelic dysplasia syndrome, WHIM syndrome and acromesomelic dysplasia, Hunter-Thompson type. No mechanistic link, trial or publication supports any of them. The scores come from the TxGNN model (deep learning) and may reflect similarities the model learned between related diseases, not biological evidence. They are computational predictions only and should not be pursued without new evidence.

**Osteoarthritis:** This is the most plausible new direction. Preclinical studies suggest sulfasalazine:
- reduces proteoglycan and collagen release from cytokine-stimulated cartilage and down-regulates metalloproteinases;
- attenuates cartilage destruction in a rat ACL transection and meniscectomy model, via inhibition of the cystine/glutamate antiporter;
- reduces inflammation and cartilage degradation in a rat model when delivered in a hyaluronic acid formulation;
- inhibits release of inflammatory mediators (leukotrienes) from human synovial tissue in vitro.

All of this evidence comes from in vitro or animal work. No human clinical data exist for osteoarthritis. Spondyloarthropathy (predicted rank 8) is already an original indication, so it is not a true repurposing candidate.

## Clinical Trial Evidence

Currently no related clinical trials registered.

## Literature Evidence

The table covers the most relevant publications for osteoarthritis. No publications are linked to the other top-ranked predictions.

| PMID | Year | Type | Journal | Key Findings |
|------|-----|------|------|---------|
| [26466556](https://pubmed.ncbi.nlm.nih.gov/26466556/) | 2016 | Preclinical (animal) | J Orthop Res | Sulfasalazine attenuated cartilage destruction in an ACL transection and meniscectomy model by inhibiting the cystine/glutamate antiporter |
| [29548914](https://pubmed.ncbi.nlm.nih.gov/29548914/) | 2018 | Preclinical (formulation/animal) | Int J Biol Macromol | Sulfasalazine-containing hyaluronic acid released the drug for up to 60 days and reduced inflammation and cartilage degradation in a rat osteoarthritis model |
| [19690126](https://pubmed.ncbi.nlm.nih.gov/19690126/) | 2009 | Preclinical (in vitro) | Rheumatology (Oxford) | Blocked proteoglycan and collagen release from cytokine-stimulated cartilage and down-regulated metalloproteinases |
| [24329131](https://pubmed.ncbi.nlm.nih.gov/24329131/) | 2014 | Preclinical (in vitro) | Mod Rheumatol | Examined the effects of sulfasalazine and tofacitinib on the protein profile of articular chondrocytes |
| [1673814](https://pubmed.ncbi.nlm.nih.gov/1673814/) | 1991 | Preclinical (in vitro) | Wien Klin Wochenschr | Sulfasalazine and its metabolites affected prostaglandin and leukotriene release from human synovial tissue (including osteoarthritis samples) |
| [35958605](https://pubmed.ncbi.nlm.nih.gov/35958605/) | 2022 | Review | Front Immunol | Review of ferroptosis in inflammatory arthritis, including osteoarthritis |
| [25413361](https://pubmed.ncbi.nlm.nih.gov/25413361/) | 2014 | Case-control (pharmacogenetic) | BMC Pharmacol Toxicol | NAT polymorphisms in Han Chinese patients with ankylosing spondylitis and their link to sulfasalazine adverse reactions |
| [19938189](https://pubmed.ncbi.nlm.nih.gov/19938189/) | 2009 | Review | World J Gastroenterol | Rheumatic manifestations of inflammatory bowel disease |
| [15922688](https://pubmed.ncbi.nlm.nih.gov/15922688/) | 2005 | Review | Am J Med | Update on the pathogenesis and management of spondyloarthritis |

Several other retrieved papers cover general rheumatology topics (telemedicine, DMARD-induced lung disease) and are not directly relevant to osteoarthritis.

<!-- review:begin nz-lic-20261106-sulfasalazine-1 -->

> **Review correction (2026-11-06)**: Originally stated: "Both New Zealand licences are cancelled, and no approved indication text is recorded for either." Removed: the number or status of Schedule listings stated here did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-sulfasalazine-1 -->

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 251615 | Salazopyrin | Sulfasalazine | Tab 500 mg | Yes |
| 251585 | Salazopyrin EN | Sulfasalazine | Tab EC 500 mg | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

<!-- review:begin nz-pk-20261224-sulfasalazine-1 -->

## Pharmacokinetics

The pharmacokinetic description below is quoted from the Pharmacokinetics section (12.3) of the US FDA-approved prescribing information for sulfasalazine. It describes the drug substance itself, not any prediction on this page; the dosage forms and approved uses covered by that label may differ from the products funded in New Zealand.

| Phase | Quoted from the US prescribing information |
|------|------|
| Absorption | "Following oral administration of 1 g of SSZ to 9 healthy males, less than 15% of a dose of SSZ is absorbed as parent drug. Detectable serum concentrations of SSZ have been found in healthy subjects within 90 minutes after the ingestion." |
| Distribution | "Following intravenous injection, the calculated volume of distribution (Vdss) for SSZ was 7.5 ± 1.6 L. SSZ is highly bound to albumin (>99.3%), while SP is only about 70% bound to albumin. Acetylsulfapyridine (AcSP), the principal metabolite of SP, is approximately 90% bound to plasma proteins." |
| Metabolism | "As mentioned above, SSZ is metabolized by intestinal bacteria to SP and 5-ASA. Approximately 15% of a dose of SSZ is absorbed as parent and is metabolized to some extent in the liver to the same two species." |
| Excretion | "Absorbed SP and 5-ASA and their metabolites are primarily eliminated in the urine either as free metabolites or as glucuronide conjugates. The majority of 5-ASA stays within the colonic lumen and is excreted as 5-ASA and acetyl-5-ASA with the feces." |

Source: [DailyMed: sulfasalazine prescribing information, Sunrise Pharmaceutical, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=d596ac59-b643-4181-80ba-f2db1cc3459c), label version 2025-12-11; accessed 2026-12-24.

<!-- review:end nz-pk-20261224-sulfasalazine-1 -->

<!-- review:begin nz-lsmpc-20261225-sulfasalazine-1 -->

## Approved Indications in New Zealand

The text below is quoted verbatim from section 4.1 Therapeutic indications of the New Zealand data sheet for Salazopyrin-EN, as published by Medsafe (New Zealand Medicines and Medical Devices Safety Authority). It is the indication approved in New Zealand for that product itself — not a prediction on this page. The data sheet was matched to this page by an exact brand name from the Pharmac Schedule (Medsafe's index lists brand names, not licence numbers); other products containing the same active ingredient may have different approved indications.

> Ulcerative Colitis and Crohn's Disease
> Adjunct in the treatment of ulcerative colitis with the usual supportive and dietary measures.

Source: [Salazopyrin-EN — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/s/SalazopyrintabENtab.pdf), section 4.1 Therapeutic indications; matched from Pharmac item 251585; accessed 2026-12-25.

<!-- review:end nz-lsmpc-20261225-sulfasalazine-1 -->

## Safety Considerations

The package insert warnings and contraindications could not be retrieved, so please refer to the package insert for these.

- **Disease contraindications (knowledge graph, not label text):** Associations include porphyria, kidney disease, liver disease, gallbladder disease, asthma, neutropenia, agranulocytosis, slow acetylator status, G6PD deficiency, glycogen storage disease, cystinuria, galactosemia, urinary tract obstruction and aplastic anemia. These should be verified against the product label.
- **Drug interactions:** The query returned 100 interactions in total. The first 20 listed include the following:
  - **Major:** prilocaine (topical), human immunoglobulin G (intravenous) and methenamine.
  - **Moderate:** NSAIDs (ketorolac, ibuprofen, celecoxib), azathioprine, nephrotoxic agents (amphotericin B, amikacin, bacitracin), acyclovir, estrogens (ethinylestradiol, estradiol), alpelisib, apalutamide and asparaginase.
  - **Minor:** folic acid.

## Conclusion and Next Steps

**Decision: Hold** (for the top-ranked predictions). Osteoarthritis is a **research question**, not a candidate ready for clinical development.

**Rationale:**
- The highest-scoring predictions are rare developmental disorders with no mechanistic, trial or literature support.
- Osteoarthritis has a plausible anti-inflammatory and cartilage-protective rationale, but the evidence is entirely in vitro or animal.
- Label safety data are missing.

<!-- review:begin nz-lic-20261106-sulfasalazine-2 -->

> **Review correction (2026-11-06)**: Originally stated: "Both New Zealand licences are cancelled, and label safety data are missing." Removed: the number or status of Schedule listings stated here did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-sulfasalazine-2 -->

**To proceed, the following is needed:**
- Package insert warnings and contraindications from Medsafe (currently a blocking gap).
- Detailed mechanism of action data from DrugBank.
- Human clinical data for osteoarthritis, starting with a systematic literature search or a pilot trial.
- A review of the osteoarthritis risk-benefit balance, including the long-term safety profile and the contraindications noted above.

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-11-06 | Removed: "Both New Zealand licences are cancelled, and no approved indication text is recorded for either" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-06 | Removed: "Both New Zealand licences are cancelled, and l" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-19 | "Detailed mechanism of action data is not available in the data compiled for this report" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: Azulfidine En-Tabs (sulfasalazine) prescribing information, Pfizer Laboratories Div Pfizer Inc](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=b9ef541a-93c8-4428-ba45-398aa0b327d1) |
| 2026-12-24 | Pharmacokinetics section added (Absorption, Distribution, Metabolism, Excretion), quoted from the US FDA-approved prescribing information | Added a sourced section | [DailyMed: sulfasalazine prescribing information, Sunrise Pharmaceutical, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=d596ac59-b643-4181-80ba-f2db1cc3459c) |
| 2026-12-25 | Section 4.1 Therapeutic indications of the New Zealand data sheet for Salazopyrin-EN added as a quotation | Added a sourced section | [Salazopyrin-EN — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/s/SalazopyrintabENtab.pdf) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

