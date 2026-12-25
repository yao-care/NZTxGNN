---
layout: default
title: Metronidazole
parent: Model Prediction Only (L5)
nav_order: 297
evidence_level: L5
indication_count: 10
last_modified_at: 2026-11-24
monitor_inn: "METRONIDAZOLE"
predicted_indications: ["pneumocystosis", "punctate epithelial keratoconjunctivitis", "ulcerative proctosigmoiditis", "nocardiosis", "postmenopausal atrophic vaginitis", "Cryptococcal meningitis", "papillary conjunctivitis", "myiasis", "cap polyposis", "ulceration of vulva"]
description: "Metronidazole: predicted new indication Pneumocystosis (evidence level L5). In New Zealand: 4 Pharmac Schedule items"
---

# Metronidazole
{: .fs-9 }

Evidence Level: **L5** | Predicted Indications: **10** 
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

## Metronidazole: Pneumocystosis
{: .text-alpha }

## One-Sentence Summary

Metronidazole is an antimicrobial originally used for anaerobic bacterial infections, giardiasis, bacterial vaginosis and related conditions.
The TxGNN model predicts it may be effective for **pneumocystosis** with a very high score, but there are **no clinical trials** and **no supporting publications** that show metronidazole works against this disease.
The data compiled for this report show that the best-supported alternative signal is **cap polyposis**, and even that rests only on case reports.

---

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | Pneumocystosis |
| TxGNN Prediction Score | 0.9999 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (4 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 4 |
| Recommended Decision | Hold |

---

## Why is This Prediction Reasonable?

According to the Mechanism of Action section of the US FDA-approved prescribing information for metronidazole: "Metronidazole, a nitroimidazole, exerts antibacterial effects in an anaerobic environment against most obligate anaerobes. Once metronidazole enters the organism by passive diffusion and activated in the cytoplasm of susceptible anaerobic bacteria, it is reduced; this process includes intra-cellular electron transport donors such as ferredoxin and transfer of an electron to the nitro group of the metronidazole leading to formation of a short-lived nitroso free radical." ([DailyMed: metronidazole prescribing information, Hospira, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=49360d6f-c8b3-420e-af75-154cf7b05255), label version 2026-11-02; accessed 2026-11-19.) Metronidazole is a nitroimidazole whose nitro group is reduced in anaerobic bacteria and protozoa, producing DNA-damaging radicals.

For pneumocystosis, this rationale does not hold. *Pneumocystis* is a fungus and has no comparable anaerobic nitroreductase target. The very high TxGNN score (0.9999) comes from the TxGNN model (deep learning) and may reflect similarities the model learned between related diseases, not biological evidence. The retrieved literature consists of general antiparasitic reviews and HIV opportunistic infection case reports. None shows metronidazole efficacy against *Pneumocystis*. In the case reports, metronidazole was given for a coexisting amoebic or diarrhoeal illness.

**Other predicted indications (ranks 2-10)**

| Rank | Disease | Score | Evidence Level | Assessment |
|------|------|------|------|------|
| 2 | Punctate epithelial keratoconjunctivitis | 0.9993 | L5 | Prediction only; no trials or literature |
| 3 | Ulcerative proctosigmoiditis | 0.9987 | L5 | Plausible indirect link through gut dysbiosis; no controlled evidence |
| 4 | Nocardiosis | 0.9986 | L5 | Weak; *Nocardia* is aerobic and standard therapy is sulfonamide-based |
| 5 | Postmenopausal atrophic vaginitis | 0.9984 | L5 | Caused by oestrogen deficiency; the only paper concerns oestrogen cream |
| 6 | Cryptococcal meningitis | 0.9983 | L5 | No mechanistic link; metronidazole has no antifungal activity |
| 7 | Papillary conjunctivitis | 0.9976 | L5 | Prediction only; no trials or literature |
| 8 | Myiasis | 0.9975 | L4 | Indirect; metronidazole is an adjunct for wound anaerobes, not larvicidal |
| 9 | Cap polyposis | 0.9973 | L4 | Best-supported candidate; case reports with a proposed dysbiosis or anti-inflammatory mechanism |
| 10 | Ulceration of vulva | 0.9972 | L5 | Context-dependent (vulvar Crohn's disease, cutaneous amebiasis) |

---

## Clinical Trial Evidence

Currently no related clinical trials registered.

---

## Literature Evidence

The ten publications retrieved for pneumocystosis are listed below. None provides evidence that metronidazole is effective against this disease.

| PMID | Year | Type | Journal | Key Findings |
|------|-----|------|------|---------|
| [1545596](https://pubmed.ncbi.nlm.nih.gov/1545596/) | 1992 | Review | Mayo Clinic Proceedings | General review of antiparasitic agents; no data on metronidazole for *Pneumocystis* |
| [7355683](https://pubmed.ncbi.nlm.nih.gov/7355683/) | 1980 | Review | American Family Physician | Lists metronidazole for amoebiasis and trichomoniasis; trimethoprim-sulfamethoxazole is the drug of choice for pneumocystis pneumonia |
| [1782741](https://pubmed.ncbi.nlm.nih.gov/1782741/) | 1991 | Review | Clinical Pharmacokinetics | Pharmacokinetic rationale for antiprotozoal therapy in normal and immunocompromised hosts |
| [2996829](https://pubmed.ncbi.nlm.nih.gov/2996829/) | 1985 | Review | Clinical Pharmacy | Treatment of infectious complications of AIDS, including *Pneumocystis carinii* pneumonia |
| [26518395](https://pubmed.ncbi.nlm.nih.gov/26518395/) | 2015 | Review | Topics in Antiviral Medicine | Overview of HIV-related opportunistic infections |
| [6282154](https://pubmed.ncbi.nlm.nih.gov/6282154/) | 1982 | Case report | Am Rev Respir Dis | *Pneumocystis* and cytomegalovirus pneumonia in a patient previously treated with metronidazole and tetracycline for diarrhoea |
| [2338506](https://pubmed.ncbi.nlm.nih.gov/2338506/) | 1990 | Case report | Kansenshogaku Zasshi | Two AIDS patients; metronidazole was used for amoebic dysentery and liver abscess |
| [6771863](https://pubmed.ncbi.nlm.nih.gov/6771863/) | 1980 | Review | Reviews of Infectious Diseases | Critique of antimicrobial prophylaxis trials |
| [16496064](https://pubmed.ncbi.nlm.nih.gov/16496064/) | 2005 | Case report | J Formos Med Assoc | Colon perforation with peritonitis in an AIDS patient with amoebic colitis and CMV infection |
| [42178576](https://pubmed.ncbi.nlm.nih.gov/42178576/) | 2026 | Case report | J Med Case Rep | *S. intermedius* cerebellar abscess as first presentation of sarcoidosis |

**Best-supported alternative signal (cap polyposis):** one case study proposes that metronidazole acts through anti-inflammatory rather than antibiotic effects ([PMID 12141801](https://pubmed.ncbi.nlm.nih.gov/12141801/)). Other reports describe remission after antibiotic regimens including metronidazole, usually with *H. pylori* eradication ([24949613](https://pubmed.ncbi.nlm.nih.gov/24949613/)), while another case was refractory to drug treatment including infliximab ([38873995](https://pubmed.ncbi.nlm.nih.gov/38873995/)). No controlled data exist.

<!-- review:begin nz-lic-20261106-metronidazole-1 -->

> **Review correction (2026-11-06)**: Originally stated: "Four of the four authorizations are valid, and no indication text is recorded for any of them." Removed: the number or status of Schedule listings stated here did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-metronidazole-1 -->

---

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 729426 | Flagyl-S | Metronidazole | Oral liq benzoate 200 mg per 5 ml | Yes |
| 250511 | Flagyl | Metronidazole | Suppos 500 mg | Yes |
| 2684446 | Metronidamed | Metronidazole | Tab 200 mg | Yes |
| 2684454 | Metronidamed | Metronidazole | Tab 400 mg | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

---

<!-- review:begin nz-pk-20261224-metronidazole-1 -->

## Pharmacokinetics

The pharmacokinetic description below is quoted from the Pharmacokinetics section (12.3) of the US FDA-approved prescribing information for metronidazole. It describes the drug substance itself, not any prediction on this page; the dosage forms and approved uses covered by that label may differ from the products funded in New Zealand.

| Phase | Quoted from the US prescribing information |
|------|------|
| Pharmacokinetics | "Healthy Subjects Following a single, intravaginal 5 gram dose of metronidazole vaginal gel (equivalent to 37.5 mg of metronidazole) to 38 healthy female subjects, a mean maximum serum metronidazole concentration of 281 ng/mL was reported (range: 134 to 464 ng/mL). The average time to achieve this C max was 9.5 hours (range: 4 to 17 hours) after dosing with metronidazole vaginal gel. This C max is approximately 2% of the mean maximum serum concentration reported in healthy subjects administered a single, oral 500 mg dose of metronidazole (mean C max = 12,785 ng/mL)." |

Source: [DailyMed: Vandazole (metronidazole) prescribing information, Upsher-smith Laboratories, LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=27d71471-8f89-4a1e-8c55-020a58961454), label version 2025-12-02; accessed 2026-12-24.

<!-- review:end nz-pk-20261224-metronidazole-1 -->

<!-- review:begin nz-lsmpc-20261225-metronidazole-1 -->

## Approved Indications in New Zealand

The text below is quoted verbatim from section 4.1 Therapeutic indications of the New Zealand data sheet for Flagyl, as published by Medsafe (New Zealand Medicines and Medical Devices Safety Authority). It is the indication approved in New Zealand for that product itself — not a prediction on this page. The data sheet was matched to this page by an exact brand name from the Pharmac Schedule (Medsafe's index lists brand names, not licence numbers); other products containing the same active ingredient may have different approved indications.

> 1. The prevention of post-operative infections due to anaerobic bacteria, particularly species of bacteroides and anaerobic streptococci.

Source: [Flagyl — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/f/Flagylsuppossusp.pdf), section 4.1 Therapeutic indications; matched from Pharmac item 250511; accessed 2026-12-25.

<!-- review:end nz-lsmpc-20261225-metronidazole-1 -->

## Safety Considerations

Package insert warnings and contraindications were not available in the data compiled for this report, so please refer to the package insert for them.

- **Disease-level contraindication signals (from the knowledge graph, not label text):** liver failure, liver disease, kidney disease, epilepsy, brain disease, peripheral neuropathy and other peripheral nervous system disease, optic nerve and visual pathway disease, blood disorders (haematologic disease, neutropenia, agranulocytosis, leukopenia, blood coagulation disease), congestive heart failure, diabetes mellitus, diabetic ketoacidosis, gout, gallbladder disease, dermatitis, non-infectious meningitis, pyoureter and substance abuse/dependence.
- **Drug Interactions:** 100 interactions were found; the first 20 reviewed include:
  - **Major:** ethanol.
  - **Moderate:** paclitaxel, adalimumab, trastuzumab emtansine, ethinylestradiol, estradiol, butalbital, amobarbital, amiodarone, celecoxib and loperamide.
  - **Minor:** abiraterone, tramadol, famotidine, salbutamol, alfuzosin, amisulpride, amitriptyline, anagrelide and propofol.

---

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The pneumocystosis prediction has no trials, no supporting literature and no plausible mechanism. The high score (0.9999) comes from the TxGNN model (deep learning) and may reflect similarities the model learned between related diseases, not biological evidence.

**To proceed, the following is needed:**
- Do not pursue pneumocystosis, cryptococcal meningitis, nocardiosis or atrophic vaginitis as repurposing targets.
- Consider **cap polyposis** as a research question, using a case series or registry design, since the disease is rare.
- Consider **ulcerative proctosigmoiditis**, **myiasis** and **vulvar ulceration** only as secondary research questions, because metronidazole's independent effect is not isolated in the available evidence.
- Obtain the Medsafe package insert to complete the safety review. This gap is blocking for safety screening.
- Obtain mechanism-of-action data, for example from DrugBank.
- Confirm the availability of any alternative metronidazole products.

<!-- review:begin nz-lic-20261106-metronidazole-2 -->

> **Review correction (2026-11-06)**: Originally stated: "Confirm the reason for cancellation of the New Zealand authorizations and the availability of any alternative metronidazole products." Removed: it said the Schedule listings were cancelled, discontinued, or not current, which did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-metronidazole-2 -->

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-11-06 | Removed: "Four of the four authorizations are valid, and no indication text is recorded for any of them" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-06 | Removed: "the reason for cancellation of the New Zealand authorizations and" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-19 | "Detailed mechanism-of-action data are not available in the data compiled for this report" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: metronidazole prescribing information, Hospira, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=49360d6f-c8b3-420e-af75-154cf7b05255) |
| 2026-12-24 | Pharmacokinetics section added (Pharmacokinetics), quoted from the US FDA-approved prescribing information | Added a sourced section | [DailyMed: Vandazole (metronidazole) prescribing information, Upsher-smith Laboratories, LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=27d71471-8f89-4a1e-8c55-020a58961454) |
| 2026-12-25 | Section 4.1 Therapeutic indications of the New Zealand data sheet for Flagyl added as a quotation | Added a sourced section | [Flagyl — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/f/Flagylsuppossusp.pdf) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

